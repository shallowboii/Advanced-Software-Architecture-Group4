import java.nio.ByteBuffer;
import java.nio.ByteOrder;
import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.time.temporal.ChronoUnit;

/** C-compatible kafka_message_t layout; offsets and enum ordinals are part of the protocol. */
public final class Wire {
    private Wire() {}

    public static final int SIZE = 1040;
    public static final int O_TYPE = 0, O_MTYPE = 4, O_MID = 36, O_BATCH = 40, O_MSGID = 104,
                     O_TS = 200, O_PARAMS = 232, O_NPARAMS = 872, O_ECODE = 880, O_EREASON = 912;
    public static final int L_NAME = 32, L_BATCH = 64, L_MSGID = 96, L_TS = 32, L_REASON = 128;
    public static final int PARAM_SIZE = 40;   // name[32] + double
    public static final int MAX_PARAMS = 16;
    private static final String[] TYPES = {"START", "STOP", "FLUSH", "IDLE", "RUNNING", "ERROR", "STOP_ACK"};

    public record Msg(String type, String machineType, int machineId, String batchId,
               String errorCode, String errorReason, double durationSeconds, String messageId) {}

    private static void putString(ByteBuffer buffer, int offset, int capacity, String value) {
        byte[] bytes = value.getBytes(StandardCharsets.US_ASCII);
        buffer.put(offset, bytes, 0, Math.min(bytes.length, capacity - 1)); // Keep the terminating NUL.
    }

    private static String getString(ByteBuffer buffer, int offset, int capacity) {
        int length = 0;
        while (length < capacity - 1 && buffer.get(offset + length) != 0) length++;
        byte[] bytes = new byte[length];
        buffer.get(offset, bytes);
        return new String(bytes, StandardCharsets.US_ASCII);
    }

    private static ByteBuffer message(int type, String machineType, int machineId,
                                      String batchId, String messageId) {
        ByteBuffer b = ByteBuffer.allocate(SIZE).order(ByteOrder.LITTLE_ENDIAN);
        b.putInt(O_TYPE, type);
        putString(b, O_MTYPE, L_NAME, machineType);
        b.putInt(O_MID, machineId);
        putString(b, O_BATCH, L_BATCH, batchId);
        putString(b, O_MSGID, L_MSGID, messageId);
        putString(b, O_TS, L_TS, Instant.now().truncatedTo(ChronoUnit.SECONDS).toString());
        return b;
    }

    public static byte[] encodeStart(String machineType, int machineId, String batchId,
                              String messageId, String paramName, double paramValue) {
        ByteBuffer b = message(0, machineType, machineId, batchId, messageId);
        putString(b, O_PARAMS, L_NAME, paramName);
        b.putDouble(O_PARAMS + L_NAME, paramValue);
        b.putLong(O_NPARAMS, 1);
        return b.array();
    }

    public static byte[] encodeStop(String machineType, int machineId, String messageId) {
        return message(1, machineType, machineId, "", messageId).array();
    }

    public static byte[] encodeFlush(String machineType, int machineId, String messageId) {
        // An empty batch targets whatever stale contents the controller has, including
        // a restarted controller that no longer remembers the scheduler's batch ID.
        return message(2, machineType, machineId, "", messageId).array();
    }

    public static byte[] encodeStatus(String type, String machineType, int machineId,
                               String batchId, String errorCode, String errorReason) {
        return encodeStatus(type, machineType, machineId, batchId, errorCode, errorReason,
                batchId + "-" + machineType + "-" + type.toLowerCase(java.util.Locale.ROOT));
    }

    public static byte[] encodeStatus(String type, String machineType, int machineId,
                               String batchId, String errorCode, String errorReason, String messageId) {
        int ordinal = switch (type) {
            case "IDLE" -> 3;
            case "RUNNING" -> 4;
            case "ERROR" -> 5;
            case "STOP_ACK" -> 6;
            default -> throw new IllegalArgumentException("Not a status: " + type);
        };
        ByteBuffer b = message(ordinal, machineType, machineId, batchId, messageId);
        putString(b, O_ECODE, L_NAME, errorCode);
        putString(b, O_EREASON, L_REASON, errorReason);
        return b.array();
    }

    /** Returns null if the payload is not a kafka_message_t. */
    public static Msg decode(byte[] p) {
        if (p == null || p.length != SIZE) {
            System.err.printf("Kafka: payload of %d bytes ignored (expected %d)%n",
                    p == null ? -1 : p.length, SIZE);
            return null;
        }
        ByteBuffer b = ByteBuffer.wrap(p).order(ByteOrder.LITTLE_ENDIAN);
        int t = b.getInt(O_TYPE);
        if (t < 0 || t >= TYPES.length) return null;
        long count = b.getLong(O_NPARAMS);
        if (count < 0 || count > MAX_PARAMS) return null;
        double duration = Double.NaN;
        for (int i = 0; i < count; i++) {
            int offset = O_PARAMS + i * PARAM_SIZE;
            if (getString(b, offset, L_NAME).equals("duration_s"))
                duration = b.getDouble(offset + L_NAME);
        }
        return new Msg(TYPES[t], getString(b, O_MTYPE, L_NAME), b.getInt(O_MID),
                getString(b, O_BATCH, L_BATCH), getString(b, O_ECODE, L_NAME),
                getString(b, O_EREASON, L_REASON), duration, getString(b, O_MSGID, L_MSGID));
    }
}
