package plant;

import java.util.LinkedHashMap;
import java.util.Locale;
import java.util.Map;

public record MachineId(String type, int id) {
    public String name() {
        return type.toUpperCase(Locale.ROOT) + "-" + id;
    }

    public static Map<String, MachineId> catalog(Map<String, Integer> counts, int base) {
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
