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
 * Loads {@link SyncConfig} from a YAML file (path on disk) or classpath fallback.
 */
public final class ConfigLoader {

    private ConfigLoader() {}

    /**
     * @param path optional filesystem path; if null/blank, falls back to classpath "application.yaml".
     */
    public static SyncConfig load(String path) throws IOException {
        Yaml yaml = new Yaml(new Constructor(SyncConfig.class, new LoaderOptions()));
        if (path != null && !path.isBlank() && Files.exists(Path.of(path))) {
            try (InputStream in = new FileInputStream(path)) {
                return yaml.loadAs(in, SyncConfig.class);
            }
        }
        try (InputStream in = ConfigLoader.class.getClassLoader().getResourceAsStream("application.yaml")) {
            if (in == null) {
                throw new IOException("application.yaml not found on classpath and no external path provided");
            }
            return yaml.loadAs(in, SyncConfig.class);
        }
    }
}
