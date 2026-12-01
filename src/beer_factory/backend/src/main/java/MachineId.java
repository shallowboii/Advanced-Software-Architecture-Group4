import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;

record MachineId(String type, int id) {
    String name() { return type.toUpperCase(Locale.ROOT) + "-" + id; }

    static Map<String, MachineId> catalog(Map<String, Integer> counts, int base) {
        Map<String, MachineId> machines = new LinkedHashMap<>();
        counts.forEach((type, count) -> {
            for (int i = 0; i < count; i++) {
                MachineId machine = new MachineId(type, base + i);
                machines.put(machine.name(), machine);
            }
        });
        return machines;
    }
}
