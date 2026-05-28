package com.neuf.mssqllogsync.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.yaml.snakeyaml.LoaderOptions;
import org.yaml.snakeyaml.Yaml;
import org.yaml.snakeyaml.constructor.Constructor;

import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.lang.reflect.Field;
import java.lang.reflect.Modifier;
import java.net.URISyntaxException;
import java.nio.file.Files;
import java.nio.file.Path;
import java.nio.file.Paths;
import java.util.ArrayList;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.Map;

/**
 * Loads {@link SyncConfig} so that <b>one</b> shaded jar can be reused across
 * environments. Resolution order (first hit wins):
 * <ol>
 *   <li>Explicit filesystem path passed in (typically {@code args[0]})</li>
 *   <li>JVM system property {@code -Dconfig.file=...}</li>
 *   <li>Environment variable {@code MSSQL_LOG_SYNC_CONFIG}</li>
 *   <li>{@code ./application.yaml} (current working directory)</li>
 *   <li>{@code <jar-dir>/application.yaml} (next to the running jar)</li>
 *   <li>Classpath {@code application-local.yaml} (IDE debug override, not packaged)</li>
 *   <li>Classpath {@code application.yaml} (template – fails the placeholder check)</li>
 * </ol>
 *
 * <p>After loading, every {@code String} field is scanned for {@code REPLACE-*}
 * placeholders; if any survive, startup is aborted with a friendly hint. This
 * guarantees the bundled template never accidentally runs in production.
 */
public final class ConfigLoader {

    private static final Logger LOG = LoggerFactory.getLogger(ConfigLoader.class);

    private static final String SYS_PROP = "config.file";
    private static final String ENV_VAR = "MSSQL_LOG_SYNC_CONFIG";
    private static final String DEFAULT_FILE_NAME = "application.yaml";
    private static final String LOCAL_RESOURCE = "application-local.yaml";
    private static final String DEFAULT_RESOURCE = "application.yaml";

    private ConfigLoader() {}

    /**
     * @param explicitPath optional filesystem path; if null/blank, walk the
     *                     resolution chain documented on the class.
     */
    public static SyncConfig load(String explicitPath) throws IOException {
        Yaml yaml = new Yaml(new Constructor(SyncConfig.class, new LoaderOptions()));

        Source source = resolveSource(explicitPath);
        SyncConfig cfg;
        try (InputStream in = source.open()) {
            cfg = yaml.loadAs(in, SyncConfig.class);
        }
        if (cfg == null) {
            throw new IOException("Config loaded from " + source.describe() + " is empty");
        }
        LOG.info("Loaded config from {}", source.describe());

        List<String> remaining = findPlaceholders(cfg);
        if (!remaining.isEmpty()) {
            String msg = "Refusing to start: configuration still contains REPLACE-* placeholders "
                    + "(loaded from " + source.describe() + "): " + remaining
                    + ". Provide a real config via one of:\n"
                    + "  1) flink run ... app.jar /abs/path/to/application.yaml\n"
                    + "  2) -D" + SYS_PROP + "=/abs/path/to/application.yaml\n"
                    + "  3) export " + ENV_VAR + "=/abs/path/to/application.yaml\n"
                    + "  4) place application.yaml next to the jar or in the working directory";
            throw new IllegalStateException(msg);
        }
        return cfg;
    }

    // ---- source resolution -------------------------------------------------

    private static Source resolveSource(String explicitPath) throws IOException {
        // 1) explicit arg
        Source s = fileSource(explicitPath, "argument");
        if (s != null) return s;
        // 2) -Dconfig.file
        s = fileSource(System.getProperty(SYS_PROP), "-D" + SYS_PROP);
        if (s != null) return s;
        // 3) env var
        s = fileSource(System.getenv(ENV_VAR), "env " + ENV_VAR);
        if (s != null) return s;
        // 4) ./application.yaml
        s = fileSource(Paths.get("").toAbsolutePath().resolve(DEFAULT_FILE_NAME).toString(), "cwd");
        if (s != null) return s;
        // 5) <jar-dir>/application.yaml
        Path jarDir = jarDirectory();
        if (jarDir != null) {
            s = fileSource(jarDir.resolve(DEFAULT_FILE_NAME).toString(), "jar-dir");
            if (s != null) return s;
        }
        // 6) classpath local override
        if (classpathExists(LOCAL_RESOURCE)) {
            return new ClasspathSource(LOCAL_RESOURCE, "classpath:" + LOCAL_RESOURCE);
        }
        // 7) classpath template (will fail placeholder check)
        if (classpathExists(DEFAULT_RESOURCE)) {
            LOG.warn("Falling back to bundled template {} – startup will fail unless placeholders are absent",
                    DEFAULT_RESOURCE);
            return new ClasspathSource(DEFAULT_RESOURCE, "classpath:" + DEFAULT_RESOURCE + " (template)");
        }
        throw new IOException("No configuration found: tried " + SYS_PROP + ", " + ENV_VAR
                + ", cwd, jar-dir and classpath resources");
    }

    private static Source fileSource(String path, String origin) {
        if (path == null || path.isBlank()) return null;
        Path p = Paths.get(path);
        if (!Files.isRegularFile(p)) return null;
        return new FileSource(p, origin + " (" + p.toAbsolutePath() + ")");
    }

    private static boolean classpathExists(String resource) {
        return ConfigLoader.class.getClassLoader().getResource(resource) != null;
    }

    private static Path jarDirectory() {
        try {
            Path codeSource = Paths.get(
                    ConfigLoader.class.getProtectionDomain().getCodeSource().getLocation().toURI());
            return Files.isDirectory(codeSource) ? codeSource : codeSource.getParent();
        } catch (URISyntaxException | NullPointerException e) {
            return null;
        }
    }

    // ---- placeholder scanning ---------------------------------------------

    private static List<String> findPlaceholders(Object root) {
        List<String> out = new ArrayList<>();
        scan(root, "", out, new IdentityHashMap<>());
        return out;
    }

    private static void scan(Object obj, String path, List<String> out, IdentityHashMap<Object, Boolean> seen) {
        if (obj == null) return;
        if (obj instanceof CharSequence) {
            String s = obj.toString();
            if (s.contains("REPLACE-")) out.add(path + "='" + s + "'");
            return;
        }
        if (obj instanceof Number || obj instanceof Boolean || obj instanceof Character) return;
        if (seen.put(obj, Boolean.TRUE) != null) return;
        if (obj instanceof Iterable) {
            int idx = 0;
            for (Object it : (Iterable<?>) obj) {
                scan(it, path + "[" + idx++ + "]", out, seen);
            }
            return;
        }
        if (obj instanceof Map) {
            for (Map.Entry<?, ?> e : ((Map<?, ?>) obj).entrySet()) {
                scan(e.getValue(), path + "." + e.getKey(), out, seen);
            }
            return;
        }
        Class<?> cls = obj.getClass();
        if (cls.getName().startsWith("java.")) return;
        for (Field f : cls.getDeclaredFields()) {
            if (Modifier.isStatic(f.getModifiers()) || f.isSynthetic()) continue;
            try {
                f.setAccessible(true);
                scan(f.get(obj), path.isEmpty() ? f.getName() : path + "." + f.getName(), out, seen);
            } catch (IllegalAccessException ignored) {
                // skip
            }
        }
    }

    // ---- source abstractions ----------------------------------------------

    private interface Source {
        InputStream open() throws IOException;
        String describe();
    }

    private static final class FileSource implements Source {
        private final Path path;
        private final String desc;
        FileSource(Path path, String desc) { this.path = path; this.desc = desc; }
        public InputStream open() throws IOException { return new FileInputStream(path.toFile()); }
        public String describe() { return desc; }
    }

    private static final class ClasspathSource implements Source {
        private final String resource;
        private final String desc;
        ClasspathSource(String resource, String desc) { this.resource = resource; this.desc = desc; }
        public InputStream open() throws IOException {
            InputStream in = ConfigLoader.class.getClassLoader().getResourceAsStream(resource);
            if (in == null) throw new IOException("Classpath resource vanished: " + resource);
            return in;
        }
        public String describe() { return desc; }
    }
}
