/** Real seconds per simulated process hour, shared with the C controllers. */
public final class SimulationClock {
    private SimulationClock() {}

    public static long realNanosForSimulatedSeconds(int simulatedSeconds, int secondsPerHour) {
        long numerator = (long) simulatedSeconds * secondsPerHour;
        // Divide before multiplying by 1e9 to avoid overflow at large scales.
        // Round the fractional nanosecond up so deadlines cannot expire early.
        return (numerator / 3600) * 1_000_000_000L
                + ((numerator % 3600) * 1_000_000_000L + 3599) / 3600;
    }

    public static int secondsPerHour() {
        return parse(System.getenv("SECONDS_PER_SIM_HOUR"));
    }

    public static int parse(String value) {
        if (value == null || value.isEmpty()) value = "1";
        try {
            int parsed = Integer.parseInt(value);
            if (parsed > 0 && value.matches("[0-9]+")) return parsed;
        } catch (NumberFormatException ignored) {
            // Report the same supported range as the C controllers.
        }
        throw new IllegalArgumentException("SECONDS_PER_SIM_HOUR must be an integer from 1 to "
                + Integer.MAX_VALUE);
    }
}
