package plant;

public final class Plant {
    private Plant() {
    }

    public record Step(String name, int count, int durationHours, String output,
            String inventoryOutput, int outputCapacity) {
    }

    public static final int TANK_STEP = 4;
    public static final Step[] STEPS = {
            new Step("mashing", 1, 2, "mash_batch", "wort", 1),
            new Step("lautering", 1, 2, "sweet_wort_batch", "sweet_wort", 1),
            new Step("boiling", 1, 1, "boiled_wort_batch", "hot_wort", 1),
            new Step("whirlpooling", 1, 1, "clarified_wort_batch", "clarified_wort", 1),
            new Step("fermentation_maturation", 24, 336, "green_beer_batch", "unfiltered_beer", 0),
            new Step("filtering", 1, 2, "filtered_beer_batch", "finished_beer", 0)
    };
    /** Instances per machine type the schedulers can use; count is only the planned number.
     *  Extra instances join at run time (machine discovery). */
    public static final int MAX_MACHINES = 64;

    public static String inventoryInput(int step) {
        return step == 0 ? null : STEPS[step - 1].inventoryOutput();
    }

    public static int stepOf(String type) {
        for (int step = 0; step < STEPS.length; step++)
            if (STEPS[step].name().equals(type))
                return step;
        return -1;
    }
}
