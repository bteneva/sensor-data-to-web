package bg.environment.monitoring.engine;

import com.google.gson.Gson;
import com.google.gson.GsonBuilder;
import com.google.gson.JsonObject;
import com.google.gson.JsonParser;

import java.io.FileWriter;
import java.net.URI;
import java.net.http.HttpClient;
import java.net.http.HttpRequest;
import java.net.http.HttpResponse;
import java.sql.*;
import java.time.Instant;
import java.time.LocalDateTime;
import java.time.format.DateTimeFormatter;
import java.time.ZoneId;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.stream.Stream;

import com.sun.net.httpserver.HttpServer;
import com.sun.net.httpserver.HttpHandler;
import com.sun.net.httpserver.HttpExchange;
import java.io.IOException;
import java.io.OutputStream;
import java.net.InetSocketAddress;
import java.nio.file.Files;
import java.nio.file.Paths;


import static bg.environment.monitoring.engine.PhpNodeEngine.getSofiaTime;

public class SensorDataToWeb {

    //private static final String DB_URL = "jdbc:sqlite:air_quality.db";
    // Проверява дали работи в Railway контейнер, ако не - ползва текущата папка
    private static final String DB_URL = System.getenv("RAILWAY_ENVIRONMENT") != null
            ? "jdbc:sqlite:/app/data/air_quality.db"
            : "jdbc:sqlite:air_quality.db";


    private static final String DATA_URL =
            "https://meter.ac/gs/health/H82/data3.raw";
    private static final String JSON_PATH = "live.json";
    // Отделна база само за брояча на превишенията (основната база не се променя)
    private static final String EXCEEDANCE_DB_URL = System.getenv("RAILWAY_ENVIRONMENT") != null
            ? "jdbc:sqlite:/app/data/exceedances.db"
            : "jdbc:sqlite:exceedances.db";
    private static final ZoneId BG_ZONE = ZoneId.of("Europe/Sofia");

    public static void main(String[] args) {

        // =========================================================
        // СТАРТИРАНЕ НА ВГРАДЕНИЯ УЕБ СЪРВЪР
        // =========================================================
        try {
            // Railway подава системна променлива PORT. Ако липсва, ползваме 8080
            String portEnv = System.getenv("PORT");
            int port = (portEnv != null) ? Integer.parseInt(portEnv) : 8080;

            HttpServer server = HttpServer.create(new InetSocketAddress(port), 0);

            // Създаваме ендпоинт /live.json
            server.createContext("/live.json", new LiveJsonHandler());
            server.createContext("/", new StaticFileHandler());

            server.createContext("/download-db", new HttpHandler() {
                @Override
                public void handle(HttpExchange exchange) throws IOException {
                    // Пътят до базата данни в Railway
                    java.io.File dbFile = new java.io.File("/app/data/air_quality.db");

                    if (dbFile.exists()) {
                        // Казваме на браузъра, че това е файл за изтегляне
                        exchange.getResponseHeaders().set("Content-Disposition", "attachment; filename=air_quality.db");
                        exchange.getResponseHeaders().set("Content-Type", "application/octet-stream");

                        // Стрийминг на файла на парчета (chunked), без зареждане в паметта
                        exchange.sendResponseHeaders(200, 0);
                        try (OutputStream os = exchange.getResponseBody();
                             java.io.InputStream in = new java.io.FileInputStream(dbFile)) {
                            in.transferTo(os);
                        }
                    } else {
                        // Ако файлът не е намерен (например локално)
                        String error = "Базата данни не е намерена на този път.";
                        byte[] errBytes = error.getBytes(java.nio.charset.StandardCharsets.UTF_8);
                        exchange.sendResponseHeaders(404, errBytes.length);
                        try (OutputStream os = exchange.getResponseBody()) {
                            os.write(errBytes);
                        }
                    }
                }
            });

            server.createContext("/api/station", new StationHistoryHandler());
            server.createContext("/api/current", new CurrentHandler());
            server.createContext("/api/recent", new RecentHandler());

            // ВРЕМЕННО: списък на файловете в /app/data с размери (за диагностика на заетото място)
            server.createContext("/list-data", exchange -> {
                StringBuilder sb = new StringBuilder();
                try (java.util.stream.Stream<java.nio.file.Path> st = Files.walk(java.nio.file.Paths.get("/app/data"))) {
                    st.filter(Files::isRegularFile).forEach(f -> {
                        try { sb.append(Files.size(f)).append("\t").append(f).append("\n"); }
                        catch (IOException ignored) { }
                    });
                } catch (IOException e) {
                    sb.append("Грешка: ").append(e.getMessage());
                }
                // Диагностика: заето място на ниво файлова система
                for (String cmd : new String[]{
                        "df -k /app/data",
                        "ls -laR /app/data",
                        "du -ax --max-depth=2 /app/data",
                        "du -sk /app /app/data"}) {
                    sb.append("\n$ ").append(cmd).append("\n");
                    try {
                        Process pr = new ProcessBuilder("sh", "-c", cmd + " 2>&1").redirectErrorStream(true).start();
                        sb.append(new String(pr.getInputStream().readAllBytes(), java.nio.charset.StandardCharsets.UTF_8));
                        pr.waitFor();
                    } catch (Exception e) {
                        sb.append("Грешка: ").append(e.getMessage()).append("\n");
                    }
                }
                byte[] out = sb.toString().getBytes(java.nio.charset.StandardCharsets.UTF_8);
                exchange.getResponseHeaders().set("Content-Type", "text/plain; charset=utf-8");
                exchange.sendResponseHeaders(200, out.length);
                try (OutputStream os = exchange.getResponseBody()) { os.write(out); }
            });

            server.setExecutor(java.util.concurrent.Executors.newFixedThreadPool(4));
            server.start();

            System.out.println(getSofiaTime() + " 🌐 Уеб сървърът стартира успешно на порт: " + port);
        } catch (Exception e) {
            System.err.println("❌ Неуспешно стартиране на уеб сървъра: " + e.getMessage());
        }


        initDatabase();

        // =========================================================
        // ТЕСТ НА WEATHER API ПРИ СТАРТ
        // =========================================================

        System.out.println(
                getSofiaTime() +
                        "🚀 Тест на WeatherAPI в реално време..."
        );

        WeatherSnapshot testWind = fetchCurrentWindAndTemp();

        System.out.println(
                getSofiaTime() +
                        " 💨 Посока на вятъра: " +
                        testWind.direction()
        );

        System.out.println(
                getSofiaTime() +
                        " 💨 Скорост на вятъра: " +
                        (testWind.speedKmh() != null
                                ? testWind.speedKmh() + " km/h"
                                : "Няма данни")
        );

        System.out.println(
                getSofiaTime() +
                        " 💨 Градус на вятъра: " +
                        (testWind.degree() != null
                                ? testWind.degree() + "°"
                                : "Няма данни")
        );

        System.out.println(
                getSofiaTime() +
                        " 🌡️ Температура WeatherAPI: " +
                        (testWind.temp() != null
                                ? testWind.temp() + " °C"
                                : "Няма данни")
        );

        System.out.println(
                getSofiaTime() +
                        " 💧 Влажност WeatherAPI: " +
                        (testWind.humidity() != null
                                ? testWind.humidity() + " %"
                                : "Няма данни")
        );

        // Попълване на липсващ вятър в базата
        fillMissingWindDegree(testWind);

        // Първоначален JSON
        exportDataToJson();

        // =========================================================
        // SCHEDULER
        // =========================================================

        ScheduledExecutorService scheduler =
                Executors.newScheduledThreadPool(3);

        // 1. H82
        scheduler.scheduleAtFixedRate(
                SensorDataToWeb::processUpdate,
                0,
                5,
                TimeUnit.MINUTES
        );

        // 2. PHP станции
        PhpNodeEngine phpEngine =
                new PhpNodeEngine(SensorDataToWeb::exportDataToJson);

        scheduler.scheduleAtFixedRate(
                phpEngine::checkAndProcess,
                0,
                5,
                TimeUnit.MINUTES
        );

        // 3. Sensor.Community
        SensorCommunityEngine sensorCommunityEngine =
                new SensorCommunityEngine(
                        SensorDataToWeb::exportDataToJson
                );

        scheduler.scheduleAtFixedRate(
                sensorCommunityEngine::checkAndProcess,
                0,
                5,
                TimeUnit.MINUTES
        );

        BobovDolEngine bobovDolEngine =
                new BobovDolEngine(() -> {
                    try {
                        exportDataToJson();
                    } catch (Exception e) {
                        e.printStackTrace();
                    }
                });
        scheduler.scheduleAtFixedRate(
                bobovDolEngine::checkAndProcess,
                0,
                1,
                TimeUnit.MINUTES
        );

        // Средночасови превишения на нормата за SO2 / NO2
        scheduler.scheduleAtFixedRate(
                SensorDataToWeb::checkHourlyExceedances,
                1,
                1,
                TimeUnit.MINUTES
        );
    }

    // =============================================================
    // СРЕДНОЧАСОВИ ПРЕВИШЕНИЯ (SO2 > 350, NO2 > 200)
    // Брояч, записан в таблица hourly_exceedance (оцелява рестарт).
    // След отчетено превишение не се отчита ново през следващия час.
    // =============================================================
    private static final String BOBOV_DOL_STATION = "ТЕЦ Бобов дол - Големо село";
    private static final double SO2_HOURLY_NORM = 350.0;
    private static final double NO2_HOURLY_NORM = 200.0;
    private static final int MIN_HOURLY_SAMPLES = 30;

    private static void checkHourlyExceedances() {
        try (Connection src = DriverManager.getConnection(DB_URL); // само четене от pollution
             Connection conn = DriverManager.getConnection(EXCEEDANCE_DB_URL)) {
            try (Statement st = conn.createStatement()) {
                st.execute("CREATE TABLE IF NOT EXISTS hourly_exceedance (" +
                        "id INTEGER PRIMARY KEY AUTOINCREMENT, " +
                        "pollutant TEXT NOT NULL, " +
                        "recorded_at TEXT NOT NULL, " +
                        "avg_value REAL)");
            }

            LocalDateTime now = LocalDateTime.now(BG_ZONE);
            DateTimeFormatter fmt = DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss");
            String cutoff = now.minusHours(1).format(fmt);

            Double so2Avg = null, no2Avg = null;
            int n = 0;
            try (java.sql.PreparedStatement ps = src.prepareStatement(
                    "SELECT AVG(so2) AS so2, AVG(no2) AS no2, COUNT(*) AS n FROM pollution " +
                            "WHERE station_name = ? AND timestamp >= ?")) {
                ps.setString(1, BOBOV_DOL_STATION);
                ps.setString(2, cutoff);
                try (ResultSet rs = ps.executeQuery()) {
                    if (rs.next()) {
                        n = rs.getInt("n");
                        so2Avg = nullableDouble(rs, "so2");
                        no2Avg = nullableDouble(rs, "no2");
                    }
                }
            }
            if (n < MIN_HOURLY_SAMPLES) {
                return;
            }

            recordExceedanceIfNew(conn, "so2", so2Avg, SO2_HOURLY_NORM, now, fmt);
            recordExceedanceIfNew(conn, "no2", no2Avg, NO2_HOURLY_NORM, now, fmt);
        } catch (Exception e) {
            System.err.println(getSofiaTime() + " ❌ Грешка при проверка на часови превишения: " + e.getMessage());
        }
    }

    private static void recordExceedanceIfNew(Connection conn, String pollutant, Double avg,
                                              double norm, LocalDateTime now,
                                              DateTimeFormatter fmt) throws Exception {
        if (avg == null || avg <= norm) {
            return;
        }
        String last = null;
        try (java.sql.PreparedStatement ps = conn.prepareStatement(
                "SELECT MAX(recorded_at) FROM hourly_exceedance WHERE pollutant = ?")) {
            ps.setString(1, pollutant);
            try (ResultSet rs = ps.executeQuery()) {
                if (rs.next()) last = rs.getString(1);
            }
        }
        if (last != null && LocalDateTime.parse(last, fmt).isAfter(now.minusHours(1))) {
            return; // вече отчетено през последния час
        }
        try (java.sql.PreparedStatement ps = conn.prepareStatement(
                "INSERT INTO hourly_exceedance(pollutant, recorded_at, avg_value) VALUES(?,?,?)")) {
            ps.setString(1, pollutant);
            ps.setString(2, now.format(fmt));
            ps.setDouble(3, avg);
            ps.executeUpdate();
        }
        System.out.println(getSofiaTime() + " 🚨 Средночасово превишение на " + pollutant + ": " + avg);
    }

    // =============================================================
    // DATABASE
    // =============================================================

    private static void initDatabase() {

        try (Connection conn = DriverManager.getConnection(DB_URL);
             Statement stmt = conn.createStatement()) {

            stmt.execute(
                    "CREATE TABLE IF NOT EXISTS pollution (" +
                            "timestamp TEXT, " +
                            "pm1 REAL, " +
                            "pm25 REAL, " +
                            "pm10 REAL, " +
                            "temp REAL, " +
                            "humidity REAL, " +
                            "pressure REAL, " +
                            "station_name TEXT, " +
                            "wind_dir TEXT, " +
                            "wind_speed REAL, " +
                            "wind_degree REAL, " +
                            "PRIMARY KEY (timestamp, station_name));"
            );

            migrateToCompositeKey(stmt);
            ensureWindColumns(stmt);
            ensureAirPollutionColumns();

            System.out.println(
                    getSofiaTime() +
                            " ✅ Базата данни е инициализирана."
            );

        } catch (Exception e) {
            e.printStackTrace();
        }
    }

    private static void migrateToCompositeKey(Statement stmt)
            throws Exception {

        try (ResultSet rs = stmt.executeQuery(
                "SELECT sql FROM sqlite_master " +
                        "WHERE type='table' AND name='pollution'")) {

            if (!rs.next()) {
                return;
            }

            String createSql = rs.getString("sql");

            if (createSql != null &&
                    createSql.contains(
                            "PRIMARY KEY (timestamp, station_name)")) {
                return;
            }
        }

        stmt.execute(
                "CREATE TABLE IF NOT EXISTS pollution_new (" +
                        "timestamp TEXT, " +
                        "pm1 REAL, " +
                        "pm25 REAL, " +
                        "pm10 REAL, " +
                        "temp REAL, " +
                        "humidity REAL, " +
                        "pressure REAL, " +
                        "station_name TEXT, " +
                        "wind_dir TEXT, " +
                        "PRIMARY KEY (timestamp, station_name));"
        );

        stmt.execute(
                "INSERT OR IGNORE INTO pollution_new " +
                        "SELECT timestamp, pm1, pm25, pm10, temp, " +
                        "humidity, pressure, station_name, wind_dir " +
                        "FROM pollution"
        );

        stmt.execute("DROP TABLE pollution");

        stmt.execute(
                "ALTER TABLE pollution_new RENAME TO pollution"
        );

        System.out.println(
                getSofiaTime() +
                        " ✅ Схемата е обновена: ключ (timestamp, station_name)."
        );
    }

    private static void ensureWindColumns(Statement stmt) {

        for (String column :
                new String[]{"wind_speed REAL", "wind_degree REAL"}) {

            try {

                stmt.execute(
                        "ALTER TABLE pollution ADD COLUMN " + column
                );

                System.out.println(
                        getSofiaTime() +
                                " ✅ Добавена е колона " + column + "."
                );

            } catch (Exception ignored) {
                // Колоната вече съществува
            }
        }
    }
    private static void ensureAirPollutionColumns() {
        String[] columns = {"so2", "no2"};

        try (Connection conn = DriverManager.getConnection(DB_URL)) {
            for (String column : columns) {
                try (Statement stmt = conn.createStatement()) {
                    stmt.execute("ALTER TABLE pollution ADD COLUMN " + column + " REAL");
                    System.out.println("✅ Добавена колона: " + column);
                } catch (SQLException e) {
                    if (e.getMessage() != null &&
                            e.getMessage().toLowerCase().contains("duplicate column name")) {
                        // Колоната вече съществува — всичко е наред.
                    } else {
                        throw e;
                    }
                }
            }
        } catch (Exception e) {
            System.err.println("❌ Грешка при добавяне на SO2/NO2 колоните: " + e.getMessage());
        }
    }

    // =============================================================
    // H82 DATA
    // =============================================================

    private static void processUpdate() {

        try {

            System.out.println(
                    getSofiaTime() +
                            " ⏱️ [SensorDataToWeb] Изтегляне на H82..."
            );

            HttpClient client = HttpClient.newHttpClient();

            HttpRequest request =
                    HttpRequest.newBuilder()
                            .uri(URI.create(DATA_URL))
                            .GET()
                            .build();

            HttpResponse<Stream<String>> response =
                    client.send(
                            request,
                            HttpResponse.BodyHandlers.ofLines()
                    );

            if (response.statusCode() == 200) {

                try (Stream<String> lines = response.body()) {

                    List<String[]> allRows =
                            lines
                                    .map(line -> line.split(","))
                                    .filter(words -> words.length >= 32)
                                    .filter(words ->
                                            !words[31].contains("time") &&
                                                    !words[31].contains("timestamp"))
                                    .toList();

                    if (!allRows.isEmpty()) {
                        saveAndExportBatch(allRows);
                    }
                }

            } else {

                System.err.println(
                        getSofiaTime() +
                                " ❌ H82 HTTP статус: " +
                                response.statusCode()
                );
            }

        } catch (Exception e) {

            System.err.println(
                    getSofiaTime() +
                            " ❌ Грешка при обработка на H82: " +
                            e.getMessage()
            );
        }
    }

    private static void saveAndExportBatch(List<String[]> rows)
            throws Exception {

        String sql =
                "INSERT OR IGNORE INTO pollution(" +
                        "timestamp, pm1, pm25, pm10, temp, humidity, " +
                        "pressure, station_name, wind_dir, " +
                        "wind_speed, wind_degree, " + "so2, no2" +
                        ") VALUES(?,?,?,?,?,?,?,?,?,?,?,?,?)";

        int inserted = 0;

        WeatherSnapshot currentWeather =
                fetchCurrentWindAndTemp();

        try (Connection conn =
                     DriverManager.getConnection(DB_URL)) {

            conn.setAutoCommit(false);

            try (PreparedStatement pstmt =
                         conn.prepareStatement(sql)) {

                for (String[] words : rows) {

                    try {

                        long unixTime =
                                Long.parseLong(words[31].trim());

                        LocalDateTime time =
                                LocalDateTime.ofInstant(
                                        Instant.ofEpochSecond(unixTime),
                                        BG_ZONE
                                );

                        String formattedTime =
                                time.toString().replace("T", " ");

                        double pm1 =
                                Double.parseDouble(words[6].trim());

                        double pm25 =
                                Double.parseDouble(words[7].trim());

                        double pm10 =
                                Double.parseDouble(words[9].trim());

                        double humidity =
                                Double.parseDouble(words[10].trim());

                        double pressure =
                                Double.parseDouble(words[14].trim());

                        String rawTemp =
                                words[15]
                                        .trim()
                                        .replace("+", "");

                        double temp =
                                Double.parseDouble(rawTemp);

                        double so2 = Double.parseDouble(words[23].trim());
                        double no2 = Double.parseDouble(words[29].trim());

                        pstmt.setString(1, formattedTime);
                        pstmt.setDouble(2, pm1);
                        pstmt.setDouble(3, pm25);
                        pstmt.setDouble(4, pm10);
                        pstmt.setDouble(5, temp);
                        pstmt.setDouble(6, humidity);
                        pstmt.setDouble(7, pressure);


                        pstmt.setString(
                                8,
                                "Големо село 1 (H82)"
                        );

                        bindWind(
                                pstmt,
                                9,
                                currentWeather
                        );
                        pstmt.setDouble(12, so2);
                        pstmt.setDouble(13, no2);

                        pstmt.addBatch();
                        inserted++;

                    } catch (Exception e) {

                        System.err.println(
                                "⚠️ Пропуснат ред от H82: " +
                                        e.getMessage()
                        );
                    }
                }

                pstmt.executeBatch();
                conn.commit();

                System.out.println(
                        getSofiaTime() +
                                " 📊 [SensorDataToWeb] " +
                                "Успешно обработени " +
                                inserted +
                                " реда за H82."
                );

            } catch (Exception e) {

                conn.rollback();

                System.err.println(
                        "❌ Грешка при транзакцията на H82: " +
                                e.getMessage()
                );
            }
        }

        exportDataToJson();
    }

    // =============================================================
    // WIND
    // =============================================================

    public static void bindWind(
            PreparedStatement pstmt,
            int startIndex,
            WeatherSnapshot wind
    ) throws Exception {

        if (wind != null) {

            if (wind.direction() != null) {
                pstmt.setString(
                        startIndex,
                        wind.direction()
                );
            } else {
                pstmt.setNull(
                        startIndex,
                        java.sql.Types.VARCHAR
                );
            }

            if (wind.speedKmh() != null) {
                pstmt.setDouble(
                        startIndex + 1,
                        wind.speedKmh()
                );
            } else {
                pstmt.setNull(
                        startIndex + 1,
                        java.sql.Types.DOUBLE
                );
            }

            if (wind.degree() != null) {
                pstmt.setDouble(
                        startIndex + 2,
                        wind.degree()
                );
            } else {
                pstmt.setNull(
                        startIndex + 2,
                        java.sql.Types.DOUBLE
                );
            }

        } else {

            pstmt.setNull(
                    startIndex,
                    java.sql.Types.VARCHAR
            );

            pstmt.setNull(
                    startIndex + 1,
                    java.sql.Types.DOUBLE
            );

            pstmt.setNull(
                    startIndex + 2,
                    java.sql.Types.DOUBLE
            );
        }
    }

    // =============================================================
    // WEATHER API
    // =============================================================

    public static WeatherSnapshot fetchCurrentWindAndTemp() {

        String apiKey =
                System.getenv("WEATHER_API_KEY");

        if (apiKey == null || apiKey.isBlank()) {

            System.err.println(
                    "❌ WEATHER_API_KEY не е зададен!"
            );

            return new WeatherSnapshot(
                    "Няма данни",
                    null,
                    null,
                    null,
                    null
            );
        }

        String urlStr =
                "https://api.weatherapi.com/v1/current.json" +
                        "?key=" + apiKey +
                        "&q=42.2933,23.0419" +
                        "&aqi=no";

        try {

            java.net.URL url =
                    new java.net.URL(urlStr);

            java.net.HttpURLConnection conn =
                    (java.net.HttpURLConnection)
                            url.openConnection();

            conn.setRequestMethod("GET");
            conn.setRequestProperty(
                    "User-Agent",
                    "Mozilla/5.0"
            );

            int responseCode =
                    conn.getResponseCode();

            if (responseCode != 200) {

                System.err.println(
                        "❌ WeatherAPI HTTP статус: " +
                                responseCode
                );

                return new WeatherSnapshot(
                        "Няма данни",
                        null,
                        null,
                        null,
                        null
                );
            }

            StringBuilder response =
                    new StringBuilder();

            try (java.io.BufferedReader in =
                         new java.io.BufferedReader(
                                 new java.io.InputStreamReader(
                                         conn.getInputStream(),
                                         java.nio.charset.StandardCharsets.UTF_8
                                 )
                         )) {

                String inputLine;

                while ((inputLine = in.readLine()) != null) {
                    response.append(inputLine);
                }
            }

            JsonObject json =
                    JsonParser.parseString(
                            response.toString()
                    ).getAsJsonObject();

            if (!json.has("current")) {

                return new WeatherSnapshot(
                        "Няма данни",
                        null,
                        null,
                        null,
                        null
                );
            }

            JsonObject currentObj =
                    json.getAsJsonObject("current");

            Double speedKmh =
                    optionalJsonDouble(
                            currentObj,
                            "wind_kph"
                    );

            Double degree =
                    optionalJsonDouble(
                            currentObj,
                            "wind_degree"
                    );

            Double temp =
                    optionalJsonDouble(
                            currentObj,
                            "temp_c"
                    );

            Double humidity =
                    optionalJsonDouble(
                            currentObj,
                            "humidity"
                    );

            String translated =
                    "Пулсиращ / Променлив";

            if (currentObj.has("wind_dir") &&
                    !currentObj.get("wind_dir").isJsonNull()) {

                String dir =
                        currentObj
                                .get("wind_dir")
                                .getAsString()
                                .trim()
                                .toUpperCase();

                translated =
                        translateWindDirection(dir);
            }

            System.out.println(
                    getSofiaTime() +
                            " 🌤️ WeatherAPI: " +
                            temp +
                            " °C / " +
                            humidity +
                            " % / " +
                            translated +
                            " / " +
                            speedKmh +
                            " km/h / " +
                            degree +
                            "°"
            );

            return new WeatherSnapshot(
                    translated,
                    speedKmh,
                    degree,
                    temp,
                    humidity
            );

        } catch (Exception e) {

            System.err.println(
                    "❌ Грешка при четене от WeatherAPI: " +
                            e.getMessage()
            );

            return new WeatherSnapshot(
                    "Пулсиращ / Променлив",
                    null,
                    null,
                    null,
                    null
            );
        }
    }

    public static String translateWindDirection(String dir) {

        return switch (dir) {

            case "N" ->
                    "Северен (С)";

            case "NNE" ->
                    "Север-североизток (С-СИ)";

            case "NE" ->
                    "Североизточен (СИ)";

            case "ENE" ->
                    "Изток-североизток (И-СИ)";

            case "E" ->
                    "Източен (И)";

            case "ESE" ->
                    "Изток-югоизток (И-ЮИ)";

            case "SE" ->
                    "Югоизточен (ЮИ)";

            case "SSE" ->
                    "Юг-югоизток (Ю-ЮИ)";

            case "S" ->
                    "Южен (Ю)";

            case "SSW" ->
                    "Юг-югозапад (Ю-ЮЗ)";

            case "SW" ->
                    "Югозападен (ЮЗ)";

            case "WSW" ->
                    "Запад-югозапад (З-ЮЗ)";

            case "W" ->
                    "Западен (З)";

            case "WNW" ->
                    "Запад-северозапад (З-СЗ)";

            case "NW" ->
                    "Северозападен (СЗ)";

            case "NNW" ->
                    "Север-северозапад (С-СЗ)";

            default ->
                    dir;
        };
    }

    private static Double optionalJsonDouble(
            JsonObject obj,
            String field
    ) {

        if (!obj.has(field) ||
                obj.get(field).isJsonNull()) {

            return null;
        }

        return obj.get(field).getAsDouble();
    }

    // =============================================================
    // EXPORT TO JSON
    // =============================================================


    // Заявка за последните замервания (Бобов дол - средни стойности за 5 минути)
    private static String buildRecentQuery(int limit) {
        final String BOBOV_DOL = "ТЕЦ Бобов дол - Големо село";
        return
                "WITH bobovdol_avg AS ( " +
                        " SELECT " +
                        "   strftime('%Y-%m-%d %H:', timestamp) || " +
                        "   printf('%02d', " +
                        "       (CAST(strftime('%M', timestamp) AS INTEGER) / 5) * 5" +
                        "   ) || ':00' AS timestamp, " +
                        "   station_name, " +
                        "   AVG(pm25) AS pm25, " +
                        "   AVG(pm10) AS pm10, " +
                        "   AVG(temp) AS temp, " +
                        "   AVG(humidity) AS humidity, " +
                        "   AVG(pressure) AS pressure, " +
                        "   AVG(wind_speed) AS wind_speed, " +
                        "   AVG(wind_degree) AS wind_degree, " +
                        "   COUNT(*) AS samples " +
                        " FROM pollution " +
                        " WHERE station_name = '" + BOBOV_DOL + "' " +
                        " GROUP BY " +
                        "   strftime('%Y-%m-%d %H:', timestamp), " +
                        "   (CAST(strftime('%M', timestamp) AS INTEGER) / 5) " +
                        " HAVING COUNT(*) = 5 " +
                        ") " +

                        "SELECT timestamp, pm25, pm10, temp, humidity, pressure, " +
                        "       station_name, wind_dir, wind_speed, wind_degree " +
                        "FROM pollution " +
                        "WHERE station_name <> '" + BOBOV_DOL + "' " +

                        "UNION ALL " +

                        "SELECT timestamp, pm25, pm10, temp, humidity, pressure, " +
                        "       station_name, NULL AS wind_dir, wind_speed, wind_degree " +
                        "FROM bobovdol_avg " +

                        "ORDER BY timestamp DESC " +
                        "LIMIT " + limit;
    }

    // Мапва ред от заявката за последни замервания към JSON обект
    private static Map<String, Object> recentRow(ResultSet rs) throws Exception {
        Map<String, Object> row = new HashMap<>();
        row.put("timestamp", rs.getString("timestamp"));
        row.put("pm25", nullableDouble(rs, "pm25"));
        row.put("pm10", nullableDouble(rs, "pm10"));
        row.put("temp", nullableDouble(rs, "temp"));
        row.put("humidity", nullableDouble(rs, "humidity"));
        row.put("pressure", nullableDouble(rs, "pressure"));
        row.put("station", rs.getString("station_name"));
        row.put("wind_dir", rs.getString("wind_dir"));
        row.put("wind_speed", nullableDouble(rs, "wind_speed"));
        row.put("wind_degree", nullableDouble(rs, "wind_degree"));
        return row;
    }

    public static void exportDataToJson() {

        List<Map<String, Object>> alerts = new ArrayList<>();
        List<Map<String, Object>> recent = new ArrayList<>();

        final String BOBOV_DOL = "ТЕЦ Бобов дол - Големо село";

        /*
         * ALERTS:
         * - Другите станции: съществуващите минутни/периодични записи.
         * - Бобов дол: средна за завършен 5-минутен интервал.
         * - Прагът се прилага върху средната стойност.
         */
        String queryAlerts =
                "WITH bobovdol_avg AS ( " +
                        " SELECT " +
                        "   strftime('%Y-%m-%d %H:', timestamp) || " +
                        "   printf('%02d', " +
                        "       (CAST(strftime('%M', timestamp) AS INTEGER) / 5) * 5" +
                        "   ) || ':00' AS timestamp, " +
                        "   station_name, " +
                        "   AVG(pm25) AS pm25, " +
                        "   AVG(pm10) AS pm10, " +
                        "   AVG(wind_speed) AS wind_speed, " +
                        "   AVG(wind_degree) AS wind_degree, " +
                        "   COUNT(*) AS samples " +
                        " FROM pollution " +
                        " WHERE station_name = '" + BOBOV_DOL + "' " +
                        "   AND timestamp >= datetime('now', '-48 hours', 'localtime') " +
                        " GROUP BY " +
                        "   strftime('%Y-%m-%d %H:', timestamp), " +
                        "   (CAST(strftime('%M', timestamp) AS INTEGER) / 5) " +
                        " HAVING COUNT(*) = 5 " +
                        ") " +

                        "SELECT timestamp, pm25, pm10, station_name, " +
                        "       wind_dir, wind_speed, wind_degree " +
                        "FROM pollution " +
                        "WHERE station_name <> '" + BOBOV_DOL + "' " +
                        "  AND timestamp >= datetime('now', '-48 hours', 'localtime') " +
                        "  AND (pm10 > 50.0 OR pm25 > 25.0) " +

                        "UNION ALL " +

                        "SELECT timestamp, pm25, pm10, station_name, " +
                        "       NULL AS wind_dir, wind_speed, wind_degree " +
                        "FROM bobovdol_avg " +
                        "WHERE pm10 > 50.0 OR pm25 > 25.0 " +

                        "ORDER BY timestamp DESC";

        /*
         * RECENT:
         * Другите станции се показват както досега.
         * Бобов дол се показва със средни стойности за 5 минути.
         */
        String queryRecent = buildRecentQuery(15);

        try (Connection conn = DriverManager.getConnection(DB_URL);
             Statement stmt = conn.createStatement()) {

            // =====================================================
            // ALERTS
            // =====================================================
            try (ResultSet rs = stmt.executeQuery(queryAlerts)) {

                while (rs.next()) {

                    Map<String, Object> row = new HashMap<>();

                    row.put("timestamp", rs.getString("timestamp"));
                    row.put("pm25", nullableDouble(rs, "pm25"));
                    row.put("pm10", nullableDouble(rs, "pm10"));
                    row.put("station", rs.getString("station_name"));
                    row.put("wind_dir", rs.getString("wind_dir"));
                    row.put("wind_speed", nullableDouble(rs, "wind_speed"));
                    row.put("wind_degree", nullableDouble(rs, "wind_degree"));

                    alerts.add(row);
                }
            }

            // =====================================================
            // RECENT
            // =====================================================
            try (ResultSet rs = stmt.executeQuery(queryRecent)) {

                while (rs.next()) {

                    Map<String, Object> row = new HashMap<>();

                    row.put("timestamp", rs.getString("timestamp"));
                    row.put("pm25", nullableDouble(rs, "pm25"));
                    row.put("pm10", nullableDouble(rs, "pm10"));
                    row.put("temp", nullableDouble(rs, "temp"));
                    row.put("humidity", nullableDouble(rs, "humidity"));
                    row.put("pressure", nullableDouble(rs, "pressure"));
                    row.put("station", rs.getString("station_name"));
                    row.put("wind_dir", rs.getString("wind_dir"));
                    row.put("wind_speed", nullableDouble(rs, "wind_speed"));
                    row.put("wind_degree", nullableDouble(rs, "wind_degree"));

                    recent.add(row);
                }
            }

            // =====================================================
            // ROOT JSON
            // =====================================================
            Map<String, Object> response = new HashMap<>();

            response.put(
                    "last_updated",
                    LocalDateTime.now(BG_ZONE)
                            .toString()
                            .replace("T", " ")
            );

            response.put("alerts", alerts);
            response.put("recent", recent);

            Gson gson = new GsonBuilder()
                    .setPrettyPrinting()
                    .create();

            try (FileWriter writer = new FileWriter(JSON_PATH)) {
                gson.toJson(response, writer);
            }

            System.out.println(
                    getSofiaTime()
                            + " 🌐 JSON обновен: "
                            + alerts.size()
                            + " аларми, "
                            + recent.size()
                            + " последни измервания."
            );


        } catch (Exception e) {

            System.err.println(
                    getSofiaTime()
                            + " ❌ Грешка при експорт на JSON: "
                            + e.getMessage()
            );

            e.printStackTrace();
        }
    }

    // =============================================================
    // NULLABLE DB VALUE
    // =============================================================

    private static Double nullableDouble(
            ResultSet rs,
            String column
    ) throws Exception {

        return rs.getObject(column) == null
                ? null
                : rs.getDouble(column);
    }

    // =============================================================
    // WIND DEGREE
    // =============================================================

    private static void fillMissingWindDegree(
            WeatherSnapshot testWind
    ) {

        // Засега не променяме съществуващата логика.
        // Тук по-късно може да се попълват липсващи
        // wind_degree стойности.

    }

    // =============================================================
    // WEATHER SNAPSHOT
    // =============================================================

    public record WeatherSnapshot(
            String direction,
            Double speedKmh,
            Double degree,
            Double temp,
            Double humidity
    ) {
    }
    // =============================================================
    // HTTP HANDLER ЗА LIVE.JSON
    // =============================================================
    static class LiveJsonHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            // Добавяме CORS хедъри, за да може фронтендът да чете файла от друг домейн
            exchange.getResponseHeaders().set("Access-Control-Allow-Origin", "*");
            exchange.getResponseHeaders().set("Content-Type", "application/json; charset=UTF-8");

            if ("GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                try {
                    // Прочитаме съдържанието на live.json
                    byte[] response = Files.readAllBytes(Paths.get(JSON_PATH));
                    exchange.sendResponseHeaders(200, response.length);
                    try (OutputStream os = exchange.getResponseBody()) {
                        os.write(response);
                    }
                } catch (IOException e) {
                    // Ако файлът все още не е генериран при първото пускане
                    String errorMsg = "{\"error\": \"Данните все още се генерират. Моля изчакайте малко.\"}";
                    byte[] response = errorMsg.getBytes(java.nio.charset.StandardCharsets.UTF_8);
                    exchange.sendResponseHeaders(404, response.length);
                    try (OutputStream os = exchange.getResponseBody()) {
                        os.write(response);
                    }
                }
            } else {
                // Разрешаваме само GET заявки
                exchange.sendResponseHeaders(405, -1);
            }
        }
    }
    // =============================================================
    // HTTP HANDLER ЗА НАЧАЛНАТА СТРАНИЦА: /api/current
    // Последни 3 измервания по станции, групирани по населени места,
    // и средночасови SO2/NO2 (последния час) от станция ТЕЦ Бобов дол.
    // =============================================================
    static class CurrentHandler implements HttpHandler {
        private static final String[][] PLACES = {
                {"Големо село", "Големо село 1 (H82)", "Големо село 2 (N321)", "ТЕЦ Бобов дол - Големо село"},
                {"Баланово", "Баланово (N330)"},
                {"Шатрово", "Шатрово (N329)"},
                {"Мало село", "Мало/Големо село - ТЕЦ (97673)"},
                {"Дупница", "Дупница - Град (43449)"}
        };

        @Override
        public void handle(HttpExchange exchange) throws IOException {
            exchange.getResponseHeaders().set("Content-Type", "application/json; charset=UTF-8");
            if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                exchange.sendResponseHeaders(405, -1);
                return;
            }
            byte[] body;
            int status = 200;
            try (Connection conn = DriverManager.getConnection(DB_URL)) {
                List<Map<String, Object>> places = new ArrayList<>();
                try (java.sql.PreparedStatement ps = conn.prepareStatement(
                        "SELECT timestamp, pm25, pm10 FROM pollution WHERE station_name = ? ORDER BY timestamp DESC LIMIT 3");
                     java.sql.PreparedStatement bobovPs = conn.prepareStatement(
                        "SELECT strftime('%Y-%m-%d %H:', timestamp) || printf('%02d', (CAST(strftime('%M', timestamp) AS INTEGER) / 5) * 5) || ':00' AS timestamp, " +
                                "AVG(pm25) AS pm25, AVG(pm10) AS pm10 " +
                                "FROM pollution WHERE station_name = ? AND timestamp >= datetime('now', '-3 hours', 'localtime') " +
                                "GROUP BY strftime('%Y-%m-%d %H:', timestamp), (CAST(strftime('%M', timestamp) AS INTEGER) / 5) " +
                                "HAVING COUNT(*) = 5 ORDER BY timestamp DESC LIMIT 3")) {
                    for (String[] place : PLACES) {
                        List<Map<String, Object>> stations = new ArrayList<>();
                        for (int i = 1; i < place.length; i++) {
                            List<Map<String, Object>> rows = new ArrayList<>();
                            boolean bobov = "ТЕЦ Бобов дол - Големо село".equals(place[i]);
                            java.sql.PreparedStatement q = bobov ? bobovPs : ps;
                            q.setString(1, place[i]);
                            try (ResultSet rs = q.executeQuery()) {
                                while (rs.next()) {
                                    Map<String, Object> r = new HashMap<>();
                                    r.put("timestamp", rs.getString("timestamp"));
                                    r.put("pm25", nullableDouble(rs, "pm25"));
                                    r.put("pm10", nullableDouble(rs, "pm10"));
                                    rows.add(r);
                                }
                            }
                            Map<String, Object> st = new HashMap<>();
                            st.put("station", place[i]);
                            st.put("rows", rows);
                            stations.add(st);
                        }
                        Map<String, Object> pl = new HashMap<>();
                        pl.put("name", place[0]);
                        pl.put("stations", stations);
                        places.add(pl);
                    }
                }

                // Средночасови SO2/NO2 за последния час (часът в БД е българско време)
                String cutoff = LocalDateTime.now(BG_ZONE).minusHours(1)
                        .format(java.time.format.DateTimeFormatter.ofPattern("yyyy-MM-dd HH:mm:ss"));
                Map<String, Object> hourly = new HashMap<>();
                try (java.sql.PreparedStatement ps = conn.prepareStatement(
                        "SELECT AVG(so2) AS so2, AVG(no2) AS no2, COUNT(*) AS n, MAX(timestamp) AS last_ts " +
                                "FROM pollution WHERE station_name = 'ТЕЦ Бобов дол - Големо село' AND timestamp >= ?")) {
                    ps.setString(1, cutoff);
                    try (ResultSet rs = ps.executeQuery()) {
                        if (rs.next() && rs.getInt("n") > 0) {
                            hourly.put("so2", nullableDouble(rs, "so2"));
                            hourly.put("no2", nullableDouble(rs, "no2"));
                            hourly.put("samples", rs.getInt("n"));
                            hourly.put("last_timestamp", rs.getString("last_ts"));
                        }
                    }
                }

                // Последни (актуални) SO2/NO2 от станция ТЕЦ Бобов дол
                Map<String, Object> latest = new HashMap<>();
                try (java.sql.PreparedStatement ps = conn.prepareStatement(
                        "SELECT timestamp, so2, no2 FROM pollution " +
                                "WHERE station_name = 'ТЕЦ Бобов дол - Големо село' AND (so2 IS NOT NULL OR no2 IS NOT NULL) " +
                                "ORDER BY timestamp DESC LIMIT 1")) {
                    try (ResultSet rs = ps.executeQuery()) {
                        if (rs.next()) {
                            latest.put("so2", nullableDouble(rs, "so2"));
                            latest.put("no2", nullableDouble(rs, "no2"));
                            latest.put("timestamp", rs.getString("timestamp"));
                        }
                    }
                }

                // Брояч на средночасовите превишения
                Map<String, Object> exceed = new HashMap<>();
                exceed.put("so2", 0);
                exceed.put("no2", 0);
                try (Connection ec = DriverManager.getConnection(EXCEEDANCE_DB_URL);
                     Statement es = ec.createStatement();
                     ResultSet rs = es.executeQuery(
                             "SELECT pollutant, COUNT(*) FROM hourly_exceedance GROUP BY pollutant")) {
                    while (rs.next()) {
                        exceed.put(rs.getString(1), rs.getInt(2));
                    }
                } catch (SQLException ignored) {
                    // таблицата още не съществува
                }

                Map<String, Object> resp = new HashMap<>();
                resp.put("exceedances", exceed);
                resp.put("places", places);
                resp.put("hourly", hourly);
                resp.put("latest", latest);
                body = new Gson().toJson(resp).getBytes(java.nio.charset.StandardCharsets.UTF_8);
            } catch (Exception e) {
                status = 500;
                body = "{\"error\":\"db error\"}".getBytes(java.nio.charset.StandardCharsets.UTF_8);
            }
            exchange.sendResponseHeaders(status, body.length);
            try (OutputStream os = exchange.getResponseBody()) { os.write(body); }
        }
    }

    // =============================================================
    // HTTP HANDLER ЗА ПОСЛЕДНИ ЗАМЕРВАНИЯ: /api/recent?limit=200
    // =============================================================
    static class RecentHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            exchange.getResponseHeaders().set("Content-Type", "application/json; charset=UTF-8");
            if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                exchange.sendResponseHeaders(405, -1);
                return;
            }
            int limit = 200;
            String raw = exchange.getRequestURI().getRawQuery();
            if (raw != null) {
                for (String part : raw.split("&")) {
                    if (part.startsWith("limit=")) {
                        try { limit = Math.max(1, Math.min(500, Integer.parseInt(part.substring(6)))); }
                        catch (NumberFormatException ignored) { }
                    }
                }
            }
            byte[] body;
            int status = 200;
            try (Connection conn = DriverManager.getConnection(DB_URL);
                 Statement stmt = conn.createStatement();
                 ResultSet rs = stmt.executeQuery(buildRecentQuery(limit))) {
                List<Map<String, Object>> rows = new ArrayList<>();
                while (rs.next()) {
                    rows.add(recentRow(rs));
                }
                Map<String, Object> resp = new HashMap<>();
                resp.put("last_updated", LocalDateTime.now(BG_ZONE).toString().replace("T", " "));
                resp.put("recent", rows);
                body = new Gson().toJson(resp).getBytes(java.nio.charset.StandardCharsets.UTF_8);
            } catch (Exception e) {
                status = 500;
                body = "{\"error\":\"db error\"}".getBytes(java.nio.charset.StandardCharsets.UTF_8);
            }
            exchange.sendResponseHeaders(status, body.length);
            try (OutputStream os = exchange.getResponseBody()) { os.write(body); }
        }
    }

    // =============================================================
    // HTTP HANDLER ЗА ИСТОРИЯ НА СТАНЦИЯ: /api/station?name=...&limit=100&offset=0&alerts_only=1
    // =============================================================
    static class StationHistoryHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            exchange.getResponseHeaders().set("Content-Type", "application/json; charset=UTF-8");
            if (!"GET".equalsIgnoreCase(exchange.getRequestMethod())) {
                exchange.sendResponseHeaders(405, -1);
                return;
            }
            Map<String, String> q = new HashMap<>();
            String raw = exchange.getRequestURI().getRawQuery();
            if (raw != null) {
                for (String part : raw.split("&")) {
                    int i = part.indexOf('=');
                    if (i > 0) {
                        q.put(part.substring(0, i), java.net.URLDecoder.decode(part.substring(i + 1), java.nio.charset.StandardCharsets.UTF_8));
                    }
                }
            }
            String name = q.get("name");
            int limit = 100;
            int offset = 0;
            try { if (q.get("limit") != null) limit = Math.max(1, Math.min(500, Integer.parseInt(q.get("limit")))); } catch (NumberFormatException ignored) { }
            try { if (q.get("offset") != null) offset = Math.max(0, Integer.parseInt(q.get("offset"))); } catch (NumberFormatException ignored) { }
            boolean alertsOnly = "1".equals(q.get("alerts_only"));

            byte[] body;
            int status = 200;
            if (name == null || name.isEmpty()) {
                status = 400;
                body = "{\"error\":\"missing name\"}".getBytes(java.nio.charset.StandardCharsets.UTF_8);
            } else {
                String where = "WHERE station_name = ?" + (alertsOnly ? " AND (pm25 > 25.0 OR pm10 > 50.0)" : "");
                List<Map<String, Object>> rows = new ArrayList<>();
                int total = 0;
                try (Connection conn = DriverManager.getConnection(DB_URL)) {
                    try (java.sql.PreparedStatement ps = conn.prepareStatement("SELECT COUNT(*) FROM pollution " + where)) {
                        ps.setString(1, name);
                        try (ResultSet rs = ps.executeQuery()) { if (rs.next()) total = rs.getInt(1); }
                    }
                    try (java.sql.PreparedStatement ps = conn.prepareStatement(
                            "SELECT timestamp, pm25, pm10, temp, humidity, pressure, wind_dir, wind_speed, wind_degree " +
                                    "FROM pollution " + where + " ORDER BY timestamp DESC LIMIT ? OFFSET ?")) {
                        ps.setString(1, name);
                        ps.setInt(2, limit);
                        ps.setInt(3, offset);
                        try (ResultSet rs = ps.executeQuery()) {
                            while (rs.next()) {
                                Map<String, Object> row = new HashMap<>();
                                row.put("timestamp", rs.getString("timestamp"));
                                row.put("pm25", nullableDouble(rs, "pm25"));
                                row.put("pm10", nullableDouble(rs, "pm10"));
                                row.put("temp", nullableDouble(rs, "temp"));
                                row.put("humidity", nullableDouble(rs, "humidity"));
                                row.put("pressure", nullableDouble(rs, "pressure"));
                                row.put("wind_dir", rs.getString("wind_dir"));
                                row.put("wind_speed", nullableDouble(rs, "wind_speed"));
                                row.put("wind_degree", nullableDouble(rs, "wind_degree"));
                                rows.add(row);
                            }
                        }
                    }
                    Map<String, Object> resp = new HashMap<>();
                    resp.put("station", name);
                    resp.put("total", total);
                    resp.put("offset", offset);
                    resp.put("rows", rows);
                    body = new Gson().toJson(resp).getBytes(java.nio.charset.StandardCharsets.UTF_8);
                } catch (Exception e) {
                    status = 500;
                    body = "{\"error\":\"db error\"}".getBytes(java.nio.charset.StandardCharsets.UTF_8);
                }
            }
            exchange.sendResponseHeaders(status, body.length);
            try (OutputStream os = exchange.getResponseBody()) { os.write(body); }
        }
    }

    // =============================================================
    // HTTP HANDLER ЗА СТАТИЧНИ ФАЙЛОВЕ (index.html, script.js и др.)
    // =============================================================
    static class StaticFileHandler implements HttpHandler {
        @Override
        public void handle(HttpExchange exchange) throws IOException {
            String path = exchange.getRequestURI().getPath();

            // Ако потребителят отвори само главния адрес (https://.../), му даваме index.html
            if (path.equals("/")) {
                path = "/index.html";
            }

            // Пътят до файла в контейнера (приемаме, че са в папка 'web' или в главната)
            // За този пример ще четем от главната папка на приложението:
            java.io.File file = new java.io.File("." + path);

            if (file.exists() && !file.isDirectory()) {
                // Определяне на Content-Type според разширението на файла
                String contentType = "text/plain";
                if (path.endsWith(".html")) contentType = "text/html; charset=UTF-8";
                else if (path.endsWith(".js")) contentType = "application/javascript; charset=UTF-8";
                else if (path.endsWith(".css")) contentType = "text/css; charset=UTF-8";

                exchange.getResponseHeaders().set("Content-Type", contentType);
                byte[] response = Files.readAllBytes(file.toPath());
                exchange.sendResponseHeaders(200, response.length);
                try (OutputStream os = exchange.getResponseBody()) {
                    os.write(response);
                }
            } else {
                // Ако файлът не съществува, връщаме грешка 404
                String notFound = "404 Not Found";
                exchange.sendResponseHeaders(404, notFound.length());
                try (OutputStream os = exchange.getResponseBody()) {
                    os.write(notFound.getBytes());
                }
            }
        }
    }


}