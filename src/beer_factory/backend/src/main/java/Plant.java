import java.util.Arrays;

/** Process order and machine counts shared by schedulers and mocks. */
public final class Plant {
    private Plant() {}

    public record Step(String name, int count, int durationHours, String output) {}

    public static final int TANK_STEP = 4;
    public static final Step[] STEPS = {
        new Step("mashing", 1, 2, "mash_batch"),
        new Step("lautering", 1, 2, "sweet_wort_batch"),
        new Step("boiling", 1, 1, "boiled_wort_batch"),
        new Step("whirlpooling", 1, 1, "clarified_wort_batch"),
        new Step("fermentation_maturation", 24, 336, "green_beer_batch"),
        new Step("filtering", 1, 2, "filtered_beer_batch")
    };
    public static final int MAX_MACHINES = Arrays.stream(STEPS).mapToInt(Step::count).max().orElseThrow();

    public static int stepOf(String type) {
        for (int step = 0; step < STEPS.length; step++)
            if (STEPS[step].name().equals(type)) return step;
        return -1;
    }
}
