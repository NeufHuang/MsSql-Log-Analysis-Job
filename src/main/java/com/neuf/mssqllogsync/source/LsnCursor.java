package com.neuf.mssqllogsync.source;

import java.io.Serializable;
import java.util.Objects;
import java.util.regex.Pattern;

/**
 * Wraps a SQL Server LSN string "XXXXXXXX:XXXXXXXX:XXXX".
 *
 * <p>Because every segment is zero-padded hex, lexicographical {@link String#compareTo}
 * yields the natural LSN order, so we keep the raw string and compare it directly.
 */
public final class LsnCursor implements Comparable<LsnCursor>, Serializable {
    private static final long serialVersionUID = 1L;

    private static final Pattern PATTERN =
            Pattern.compile("^[0-9A-Fa-f]{8}:[0-9A-Fa-f]{8}:[0-9A-Fa-f]{4}$");

    public static final LsnCursor ZERO = new LsnCursor("00000000:00000000:0000");

    private final String value;

    private LsnCursor(String value) {
        this.value = value;
    }

    public static LsnCursor of(String value) {
        if (value == null || !PATTERN.matcher(value).matches()) {
            throw new IllegalArgumentException("Invalid LSN: " + value);
        }
        return new LsnCursor(value.toUpperCase());
    }

    /** Allow caller to skip validation when reading from trusted query results. */
    public static LsnCursor ofTrusted(String value) {
        return new LsnCursor(value == null ? null : value.toUpperCase());
    }

    public String value() { return value; }

    @Override
    public int compareTo(LsnCursor o) {
        return this.value.compareTo(o.value);
    }

    @Override
    public boolean equals(Object o) {
        if (this == o) return true;
        if (!(o instanceof LsnCursor)) return false;
        return Objects.equals(value, ((LsnCursor) o).value);
    }

    @Override
    public int hashCode() { return Objects.hashCode(value); }

    @Override
    public String toString() { return value; }
}
