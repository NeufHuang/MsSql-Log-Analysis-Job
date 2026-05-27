package com.neuf.mssqllogsync.config;

import org.yaml.snakeyaml.LoaderOptions;
import org.yaml.snakeyaml.Yaml;
import org.yaml.snakeyaml.constructor.Constructor;

import java.io.FileInputStream;
import java.io.IOException;
import java.io.InputStream;
import java.nio.file.Files;
import java.nio.file.Path;

/**
 * Loads {@link SyncConfig}. Resolution order:
 * <ol>
 *   <li>Explicit filesystem path passed to {@link #load(String)}</li>
 *   <li>Classpath resource {@code application-local.yaml} (developer override, git-ignored)</li>
 *   <li>Classpath resource {@code application.yaml} (template / production default)</li>
 * </ol>
 */
public final class ConfigLoader {

    private static final String LOCAL_RESOURCE = "application-local.yaml";
    private static final String DEFAULT_RESOURCE = "application.yaml";

    private ConfigLoader() {}

    /**
     * @param path optional filesystem path; if null/blank, falls back to classpath resources.
     */
    public static SyncConfig load(String path) throws IOException {
        Yaml yaml = new Yaml(new Constructor(SyncConfig.class, new LoaderOptions()));
        if (path != null && !path.isBlank() && Files.exists(Path.of(path))) {
            try (InputStream in = new FileInputStream(path)) {
                return yaml.loadAs(in, SyncConfig.class);
            }
        }
        ClassLoader cl = ConfigLoader.class.getClassLoader();
        try (InputStream in = cl.getResourceAsStream(LOCAL_RESOURCE)) {
            if (in != null) {
                return yaml.loadAs(in, SyncConfig.class);
            }
        }
        try (InputStream in = cl.getResourceAsStream(DEFAULT_RESOURCE)) {
            if (in == null) {
                throw new IOException("Neither " + LOCAL_RESOURCE + " nor " + DEFAULT_RESOURCE
                        + " found on classpath and no external path provided");
            }
            return yaml.loadAs(in, SyncConfig.class);
        }
    }
}
