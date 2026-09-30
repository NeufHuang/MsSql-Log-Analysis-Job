package com.neuf.mssqllogsync.config;

import org.slf4j.Logger;
import org.slf4j.LoggerFactory;
import org.yaml.snakeyaml.LoaderOptions;
import org.yaml.snakeyaml.Yaml;
import org.yaml.snakeyaml.constructor.Construct;
import org.yaml.snakeyaml.constructor.Constructor;
import org.yaml.snakeyaml.introspector.Property;
import org.yaml.snakeyaml.nodes.Node;
import org.yaml.snakeyaml.nodes.NodeId;
import org.yaml.snakeyaml.nodes.NodeTuple;
import org.yaml.snakeyaml.nodes.Tag;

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
 *
 * <p>Unknown YAML keys (typos like {@code batchSize}, or options renamed/moved
 * between versions) fail startup instead of being silently ignored — see
 * {@link StrictBeanConstructor}.
 */
public final class ConfigLoader {

    /**
     * SnakeYAML bean constructor that rejects mapping keys with no matching
     * property on the target class. Plain {@link Constructor} drops such keys
     * silently, so a misspelled or stale config option would run with default
     * values while the operator believes it took effect.
     *
     * <p>Works by wrapping the MAPPING node-id constructor: every bean mapping
     * (root and nested) is dispatched through it, its concrete type resolved the
     * same way SnakeYAML does (class-tag lookup for the root, property-type
     * pre-resolution for children), then each scalar key is verified against the
     * bean's readable properties before stock construction proceeds. Plain Map /
     * Collection payloads are passed through unchecked.
     */
    static final class StrictBeanConstructor extends Constructor {

        StrictBeanConstructor(Class<?> rootType, LoaderOptions loaderOptions) {
            super(rootType, loaderOptions);
            Construct original = yamlClassConstructors.get(NodeId.mapping);
            if (original instanceof ConstructMapping) {
                yamlClassConstructors.put(NodeId.mapping, new StrictMapping((ConstructMapping) original));
            }
        }

        /** Resolve the bean class for a mapping node the way ConstructMapping.construct does. */
        private Class<?> beanTypeFor(org.yaml.snakeyaml.nodes.MappingNode mn, Construct delegate) {
            Class<?> t = mn.getType();
            if (t != null && t != Object.class) return t; // property type already set by parent step
            Tag tag = mn.getTag();
            Class<?> byTag = typeTags.get(tag);
            if (byTag != null) return byTag;
            try {
                String value = tag.getValue();
                String name = value.startsWith(Tag.PREFIX)
                        ? value.substring(Tag.PREFIX.length()) : value;
                return getClassForName(name);
            } catch (ClassNotFoundException e) {
                return null; // not a bean mapping — leave to the delegate
            }
        }

        /** Property lookup mirroring ConstructMapping.getProperty (null when absent). */
        private Property findProperty(Class<?> type, String name) {
            org.yaml.snakeyaml.TypeDescription td = typeDefinitions.get(type);
            if (td != null) {
                Property p = td.getProperty(name);
                if (p != null) return p;
            }
            try {
                for (Property p : getPropertyUtils().getProperties(type)) {
                    if (p.getName().equals(name)) return p;
                }
            } catch (RuntimeException e) {
                return null;
            }
            return null;
        }

        private final class StrictMapping implements Construct {
            private final ConstructMapping delegate;

            StrictMapping(ConstructMapping delegate) { this.delegate = delegate; }

            @Override
            public Object construct(Node node) {
                checkKeys(node);
                return delegate.construct(node);
            }

            @Override
            public void construct2ndStep(Node node, Object object) {
                checkKeys(node);
                delegate.construct2ndStep(node, object);
            }

            private void checkKeys(Node node) {
                if (!(node instanceof org.yaml.snakeyaml.nodes.MappingNode)) return;
                org.yaml.snakeyaml.nodes.MappingNode mn = (org.yaml.snakeyaml.nodes.MappingNode) node;
                Class<?> beanType = beanTypeFor(mn, delegate);
                if (beanType == null || beanType == Object.class
                        || Map.class.isAssignableFrom(beanType)
                        || java.util.Collection.class.isAssignableFrom(beanType)) {
                    return; // plain data map / list-of-maps — keys are values, not options
                }
                for (NodeTuple tuple : mn.getValue()) {
                    Node keyNode = tuple.getKeyNode();
                    if (!(keyNode instanceof org.yaml.snakeyaml.nodes.ScalarNode)) continue;
                    String name = ((org.yaml.snakeyaml.nodes.ScalarNode) keyNode).getValue();
                    if (findProperty(beanType, name) == null) {
                        throw new UnknownPropertyException(beanType, name, keyNode.getStartMark(),
                                "Unknown configuration property '" + name + "' on class: "
                                        + beanType.getName() + " at line "
                                        + (keyNode.getStartMark().getLine() + 1)
                                        + ". Fix the typo or remove the obsolete option.");
                    }
                }
            }
        }
    }

    /** Thrown for unknown config keys; message surfaces through Yaml load. */
    static final class UnknownPropertyException extends org.yaml.snakeyaml.error.YAMLException {
        private static final long serialVersionUID = 1L;
        final Class<?> beanType;
        final String propertyName;
        final org.yaml.snakeyaml.error.Mark mark;
        UnknownPropertyException(Class<?> beanType, String propertyName,
                                 org.yaml.snakeyaml.error.Mark mark, String message) {
            super(message);
            this.beanType = beanType;
            this.propertyName = propertyName;
            this.mark = mark;
        }
    }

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
        Yaml yaml = new Yaml(new StrictBeanConstructor(SyncConfig.class, new LoaderOptions()));

        Source source = resolveSource(explicitPath);
        SyncConfig cfg;
        try (InputStream in = source.open()) {
            cfg = yaml.loadAs(in, SyncConfig.class);
        } catch (org.yaml.snakeyaml.error.YAMLException e) {
            throw new IllegalStateException("Invalid configuration in " + source.describe() + ": "
                    + e.getMessage(), e);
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
