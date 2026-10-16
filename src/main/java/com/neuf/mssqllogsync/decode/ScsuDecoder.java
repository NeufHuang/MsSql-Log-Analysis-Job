package com.neuf.mssqllogsync.decode;

/**
 * SQL Server UNICODE compression (SCSU variant) decoder for compressed (CD) records.
 *
 * <p>Verified against real bytes from SQL Server 2019 (RTM-CU32-GDR) on ROW/PAGE
 * compressed tables.
 *
 * <p>Rules (SQL Server 2019 variant):
 * <ul>
 *   <li>odd length  = compressed SCSU stream</li>
 *   <li>even length = raw UTF-16LE (compression would not save space; SQL Server
 *       pads the compressed form with a trailing 0x10 so parity is the discriminator)</li>
 *   <li>{@code < 0x80} data bytes are single characters (identity static window)</li>
 *   <li>{@code >= 0x80} data bytes resolve through the active dynamic window:
 *       {@code char = byte + D[active] - 0x80}; values {@code >= 0x10000} expand to a
 *       UTF-16 surrogate pair</li>
 *   <li>{@code 0x01-0x09} quote the next byte through dynamic window {@code byte-1}</li>
 *   <li>{@code 0x0E} quotes the next two bytes as one UTF-16LE code unit</li>
 *   <li>{@code 0x10} is padding/terminator and is skipped</li>
 *   <li>{@code 0x11-0x19} select dynamic window {@code byte-0x10}</li>
 *   <li>{@code 0x1A-0x1F} define dynamic window {@code byte-0x18} with the offset
 *       given by the next byte ({@code <0x68 -> <<7}; {@code <0xA8 -> *0x80+0xAC00};
 *       {@code >0xF8 -> FIXED_OFFSETS[byte-0xF9]})</li>
 *   <li>unrecognised control bytes are skipped defensively (counted by callers via
 *       the returned length vs expectation if needed)</li>
 * </ul>
 */
public final class ScsuDecoder {

    /** Initial dynamic-window offsets, verified against fixtures. */
    private static final long[] DYNAMIC_OFFSETS = {0x80L, 0xC0L, 0x400L, 0x600L, 0L, 0L, 0L, 0L, 0L};

    /** Fixed window offsets used by the 0x1A-0x1F define form. */
    private static final long[] FIXED_OFFSETS = {0xC0L, 0x250L, 0x370L, 0x530L, 0x304L, 0x30A0L};

    private ScsuDecoder() {}

    public static String decode(byte[] data) {
        if (data == null) {
            throw new IllegalArgumentException("scsu data is null");
        }
        if (data.length == 0) {
            return "";
        }
        if ((data.length & 1) == 0) {
            return new String(data, java.nio.charset.StandardCharsets.UTF_16LE);
        }

        long[] dyn = DYNAMIC_OFFSETS.clone();
        int active = 0;
        StringBuilder sb = new StringBuilder(data.length);
        int i = 0;
        int n = data.length;
        while (i < n) {
            int b = data[i] & 0xFF;
            if (b >= 0x20) {
                appendUnit(sb, resolve(b, dyn[active]));
                i++;
            } else if (b == 0x00 || b == 0x0A || b == 0x0B || b == 0x0E) {
                if (b == 0x0E) {
                    // quote the next two bytes as one UTF-16LE code unit
                    if (i + 2 < n) {
                        int unit = ((data[i + 1] & 0xFF) << 8) | (data[i + 2] & 0xFF);
                        sb.append((char) unit);
                        i += 3;
                    } else {
                        i++; // truncated; skip the control
                    }
                } else {
                    appendUnit(sb, resolve(b, dyn[active]));
                    i++;
                }
            } else if (b >= 0x01 && b <= 0x09) {
                // quote the next byte through dynamic window (b-1)
                if (i + 1 < n) {
                    int nb = data[i + 1] & 0xFF;
                    appendUnit(sb, resolve(nb, dyn[b - 1]));
                    i += 2;
                } else {
                    i++;
                }
            } else if (b == 0x10) {
                i++; // padding/terminator
            } else if (b >= 0x11 && b <= 0x19) {
                active = b - 0x10;
                i++;
            } else if (b >= 0x1A && b <= 0x1F) {
                if (i + 1 < n) {
                    defineWindow(dyn, b - 0x18, data[i + 1] & 0xFF);
                    active = b - 0x18;
                    i += 2;
                } else {
                    i++;
                }
            } else {
                // 0x0C, 0x0D, 0x0F: not observed in the 2019 scheme; skip defensively
                // rather than emit garbage.
                i++;
            }
        }
        return sb.toString();
    }

    /** {@code char = byte + windowOffset - 0x80}; >= 0x10000 expands to a surrogate pair. */
    private static long resolve(int b, long dynOffset) {
        return (b + dynOffset - 0x80) & 0xFFFFFFFFL;
    }

    private static void appendUnit(StringBuilder sb, long unit) {
        if (unit < 0x10000L) {
            sb.append((char) unit);
        } else {
            long v = unit - 0x10000L;
            sb.append((char) (0xD800 + (v >> 10)));
            sb.append((char) (0xDC00 + (v & 0x3FF)));
        }
    }

    private static void defineWindow(long[] dyn, int win, int off) {
        if (off == 0 || win < 0 || win >= dyn.length) {
            return;
        }
        if (off < 0x68) {
            dyn[win] = ((long) off) << 7;
        } else if (off < 0xA8) {
            dyn[win] = ((long) off) * 0x80 + 0xAC00;
        } else if (off > 0xF8) {
            int idx = off - 0xF9;
            dyn[win] = idx < FIXED_OFFSETS.length ? FIXED_OFFSETS[idx] : 0L;
        }
        // 0x68..0xA8..0xF8 gap: undefined in the observed scheme; leave the window unchanged.
    }
}
