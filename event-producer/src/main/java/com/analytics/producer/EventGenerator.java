package com.analytics.producer;

import com.analytics.common.EventType;
import com.analytics.common.OrderEvent;

import java.math.BigDecimal;
import java.math.RoundingMode;
import java.time.Instant;
import java.util.Locale;
import java.util.Objects;
import java.util.Random;
import java.util.UUID;

/**
 * Generates synthetic but plausibly shaped e-commerce events.
 *
 * <p>The realism here exists to give the downstream anomaly detector something meaningful to work
 * against. Three properties matter:
 *
 * <ul>
 *   <li><b>Product popularity is Zipfian.</b> Real catalogues have a small head of best sellers
 *       and a very long tail. A uniform product distribution would make every per-product
 *       aggregate look identical and make anomaly detection trivial and meaningless.</li>
 *   <li><b>Order amounts are log-normal around a per-category base price.</b> Prices are
 *       positive, right-skewed and multiplicative in nature, which is exactly what a log-normal
 *       describes. A uniform or Gaussian amount would produce a symmetric revenue distribution
 *       that no real store exhibits, and would make average order value uninteresting.</li>
 *   <li><b>Event types follow a funnel.</b> Views greatly outnumber cart adds, which outnumber
 *       orders. This keeps the ratio between browsing and revenue events realistic.</li>
 * </ul>
 *
 * <p>This class is pure JDK: no Kafka, no Jackson, no logging. That keeps it directly unit
 * testable and independently compilable, which matters because the statistical behaviour is the
 * part most worth testing.
 *
 * <p>Instances are <b>not</b> thread safe: {@link Random} is not, and the generator is intended to
 * be driven from the single producer loop.
 */
public final class EventGenerator {

    /** Product categories. Order is stable; index 0 is the default burst target. */
    public static final String[] CATEGORIES = {
            "ELECTRONICS", "FASHION", "HOME_KITCHEN", "BOOKS", "SPORTS", "GROCERY"
    };

    /** Geographic regions. */
    public static final String[] REGIONS = {
            "AP_SOUTH", "US_EAST", "US_WEST", "EU_WEST", "AP_SOUTHEAST"
    };

    /** Typical order value per category, in the same order as {@link #CATEGORIES}. */
    private static final double[] CATEGORY_BASE_PRICE = {
            420.00,  // ELECTRONICS
            65.00,   // FASHION
            110.00,  // HOME_KITCHEN
            18.00,   // BOOKS
            85.00,   // SPORTS
            32.00    // GROCERY
    };

    /** Spread of the log-normal price distribution per category. */
    private static final double[] CATEGORY_PRICE_SIGMA = {
            0.75, 0.55, 0.60, 0.40, 0.65, 0.45
    };

    /** Number of distinct products in the synthetic catalogue. */
    public static final int PRODUCT_COUNT = 500;

    /** Number of distinct users. */
    public static final int USER_COUNT = 10_000;

    /** Zipf exponent. ~1.1 is a commonly observed value for retail demand. */
    private static final double ZIPF_EXPONENT = 1.1;

    /**
     * Funnel weights for event types, in the order of {@link EventType#values()}.
     * Views dominate, orders are comparatively rare.
     */
    private static final double[] EVENT_TYPE_WEIGHTS = {
            8.0,   // ORDER_CREATED
            7.0,   // PAYMENT_COMPLETED
            6.0,   // ORDER_SHIPPED
            1.0,   // ORDER_CANCELLED
            60.0,  // PRODUCT_VIEWED
            18.0   // CART_ADDED
    };

    private final Random random;
    private final double[] zipfCumulative;
    private final double[] eventTypeCumulative;

    /**
     * Creates a generator with a fixed seed.
     *
     * @param seed RNG seed; the same seed reproduces the same event stream
     */
    public EventGenerator(long seed) {
        this.random = new Random(seed);
        this.zipfCumulative = buildZipfCumulative(PRODUCT_COUNT, ZIPF_EXPONENT);
        this.eventTypeCumulative = buildCumulative(EVENT_TYPE_WEIGHTS);
    }

    /**
     * Whether the given category name is part of the synthetic catalogue.
     *
     * @param category the candidate category, expected already upper cased
     * @return true if known
     */
    public static boolean isKnownCategory(String category) {
        for (String c : CATEGORIES) {
            if (c.equals(category)) {
                return true;
            }
        }
        return false;
    }

    /**
     * Generates the next event.
     *
     * @param now           the event timestamp to stamp on the event
     * @param burstCategory when non-null, this category is over-sampled and its amounts inflated,
     *                      simulating a genuine demand spike the anomaly detector should catch
     * @param burstFactor   how much more likely the burst category is, and how much its order
     *                      values are inflated; ignored when {@code burstCategory} is null
     * @return a freshly generated event
     */
    public OrderEvent next(Instant now, String burstCategory, double burstFactor) {
        Objects.requireNonNull(now, "now must not be null");

        int categoryIndex = pickCategoryIndex(burstCategory, burstFactor);
        String category = CATEGORIES[categoryIndex];
        boolean bursting = burstCategory != null && category.equals(burstCategory);

        EventType eventType = pickEventType();
        int productIndex = pickZipfProduct();
        int quantity = pickQuantity();

        BigDecimal amount = eventType.isRevenueBearing() || eventType == EventType.PAYMENT_COMPLETED
                ? pickAmount(categoryIndex, quantity, bursting ? burstFactor : 1.0)
                : BigDecimal.ZERO;

        return new OrderEvent(
                "o-" + UUID.randomUUID(),
                String.format(Locale.ROOT, "u-%06d", random.nextInt(USER_COUNT)),
                String.format(Locale.ROOT, "p-%04d", productIndex),
                quantity,
                amount,
                category,
                eventType,
                now,
                REGIONS[random.nextInt(REGIONS.length)]);
    }

    /**
     * Picks a category index, over-sampling the burst category when a burst is active.
     */
    private int pickCategoryIndex(String burstCategory, double burstFactor) {
        double[] weights = new double[CATEGORIES.length];
        for (int i = 0; i < CATEGORIES.length; i++) {
            weights[i] = 1.0;
            if (burstCategory != null && CATEGORIES[i].equals(burstCategory)) {
                weights[i] = burstFactor;
            }
        }
        return sample(buildCumulative(weights));
    }

    private EventType pickEventType() {
        return EventType.values()[sample(eventTypeCumulative)];
    }

    /**
     * Samples a product index from the Zipf distribution. Index 0 is the most popular product.
     */
    private int pickZipfProduct() {
        return sample(zipfCumulative);
    }

    /**
     * Quantity is heavily skewed toward 1, as in real baskets.
     */
    private int pickQuantity() {
        double u = random.nextDouble();
        if (u < 0.70) {
            return 1;
        }
        if (u < 0.90) {
            return 2;
        }
        if (u < 0.97) {
            return 3;
        }
        return 4 + random.nextInt(4);
    }

    /**
     * Draws a log-normal unit price for the category, multiplies by quantity, and applies the
     * burst inflation factor.
     *
     * @return a strictly positive amount at scale 2
     */
    private BigDecimal pickAmount(int categoryIndex, int quantity, double inflation) {
        double mu = Math.log(CATEGORY_BASE_PRICE[categoryIndex]);
        double sigma = CATEGORY_PRICE_SIGMA[categoryIndex];
        double unitPrice = Math.exp(mu + sigma * random.nextGaussian());

        // Guard against the extreme tail producing absurd or non-finite values.
        double capped = Math.min(unitPrice, CATEGORY_BASE_PRICE[categoryIndex] * 25.0);
        double total = capped * quantity * inflation;
        if (!Double.isFinite(total) || total < 0.01) {
            total = 0.01;
        }

        return BigDecimal.valueOf(total).setScale(2, RoundingMode.HALF_UP);
    }

    /**
     * Builds the cumulative distribution for a Zipf law over {@code n} ranks.
     */
    private static double[] buildZipfCumulative(int n, double exponent) {
        double[] weights = new double[n];
        for (int i = 0; i < n; i++) {
            weights[i] = 1.0 / Math.pow(i + 1.0, exponent);
        }
        return buildCumulative(weights);
    }

    /**
     * Normalises weights into an ascending cumulative distribution ending at exactly 1.0.
     */
    private static double[] buildCumulative(double[] weights) {
        double total = 0.0;
        for (double w : weights) {
            total += w;
        }
        double[] cumulative = new double[weights.length];
        double running = 0.0;
        for (int i = 0; i < weights.length; i++) {
            running += weights[i];
            cumulative[i] = running / total;
        }
        // Defend against floating point drift leaving the last entry a hair below 1.0,
        // which would make sample() fall through and return an out-of-range index.
        cumulative[cumulative.length - 1] = 1.0;
        return cumulative;
    }

    /**
     * Inverse-CDF sample from a cumulative distribution.
     */
    private int sample(double[] cumulative) {
        double u = random.nextDouble();
        for (int i = 0; i < cumulative.length; i++) {
            if (u < cumulative[i]) {
                return i;
            }
        }
        return cumulative.length - 1;
    }
}
