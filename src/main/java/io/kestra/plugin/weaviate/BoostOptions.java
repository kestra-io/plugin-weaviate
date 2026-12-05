package io.kestra.plugin.weaviate;

import java.util.List;
import java.util.regex.Pattern;

import io.swagger.v3.oas.annotations.media.Schema;
import io.weaviate.client6.v1.api.collections.query.Boost;
import lombok.Builder;
import lombok.Value;
import lombok.extern.jackson.Jacksonized;

@Value
@Builder
@Jacksonized
@Schema(
    title = "Boost",
    description = """
        Moves matching results up without removing the others. The search finds `depth` candidates, then the final score is
        `(1 - weight)` of the search score plus `weight` of the boost score."""
)
public class BoostOptions {
    // The server ignores a duration it can't parse, so a typo would silently turn the boost off.
    private static final Pattern DURATION = Pattern.compile("\\d+(\\.\\d+)?[dhms]");

    @Schema(title = "How much the boost counts", description = "Between 0 (no effect) and 1 (ranks only by the boost). Defaults to the server default (0.5).")
    Double weight;

    @Schema(title = "Number of candidates to re-rank", description = "Defaults to the server default (100).")
    Integer depth;

    @Schema(title = "What to boost by", description = "1 to 20 conditions.")
    List<Condition> conditions;

    Boost toBoost() {
        if (conditions == null || conditions.isEmpty()) {
            throw new IllegalArgumentException("`boost.conditions` needs at least one condition.");
        }
        if (weight != null && (weight < 0 || weight > 1)) {
            throw new IllegalArgumentException("`boost.weight` must be between 0 and 1, got " + weight + ".");
        }
        return Boost.blend(
            weight == null ? null : weight.floatValue(),
            depth,
            conditions.stream().map(Condition::toBoost).toArray(Boost[]::new)
        );
    }

    @Value
    @Builder
    @Jacksonized
    @Schema(title = "Boost condition")
    public static class Condition {
        @Schema(
            title = "Condition type",
            description = """
                TIME_DECAY favors dates close to `origin`, NUMERIC_DECAY favors numbers close to `origin`, PROPERTY_VALUE favors
                higher numbers, and FILTER favors objects that match `filter`."""
        )
        Type type;

        @Schema(title = "Property to boost by", description = "Required, except for FILTER.")
        String property;

        @Schema(title = "Best value", description = "TIME_DECAY: an RFC 3339 date such as `2025-01-31T00:00:00Z`, or `now` (default). NUMERIC_DECAY: a number, required.")
        String origin;

        @Schema(
            title = "Distance from `origin` where the score falls to `decay`",
            description = "Required for TIME_DECAY, as a duration such as `30d`, `12h`, `30m` or `45s`, and for NUMERIC_DECAY, as a number."
        )
        String scale;

        @Schema(title = "Distance from `origin` that keeps the full score", description = "TIME_DECAY and NUMERIC_DECAY, in the same format as `scale`. Defaults to 0.")
        String offset;

        @Schema(title = "Shape of the decay", description = "TIME_DECAY and NUMERIC_DECAY. Defaults to EXPONENTIAL.")
        Boost.Curve curve;

        @Schema(title = "Score at `scale`", description = "TIME_DECAY and NUMERIC_DECAY. Defaults to 0.5.")
        Double decay;

        @Schema(title = "Dampens large values", description = "PROPERTY_VALUE only.")
        Boost.Modifier modifier;

        @Schema(title = "Filter that objects should match", description = "FILTER only. LIKE, IS_NULL and geo filters are not supported by Weaviate here.")
        FilterCondition filter;

        @Schema(title = "Weight relative to the other conditions", description = "Defaults to 1. Negative values move matches down.")
        Double weight;

        private Boost toBoost() {
            if (type == null) {
                throw new IllegalArgumentException("`type` is required for each boost condition.");
            }
            return switch (type) {
                case TIME_DECAY -> Boost.timeDecay(required(property, "property"), duration(required(scale, "scale"), "scale"), b -> {
                    if (origin != null) {
                        b.origin(origin);
                    }
                    if (offset != null) {
                        b.offset(duration(offset, "offset"));
                    }
                    if (curve != null) {
                        b.curve(curve);
                    }
                    if (decay != null) {
                        b.decay(decay.floatValue());
                    }
                    return weighted(b);
                });
                case NUMERIC_DECAY -> Boost.numericDecay(
                    required(property, "property"), number(required(origin, "origin"), "origin"), number(required(scale, "scale"), "scale"), b -> {
                        if (offset != null) {
                            b.offset(number(offset, "offset"));
                        }
                        if (curve != null) {
                            b.curve(curve);
                        }
                        if (decay != null) {
                            b.decay(decay.floatValue());
                        }
                        return weighted(b);
                    }
                );
                case PROPERTY_VALUE -> Boost.numericProperty(required(property, "property"), b -> {
                    if (modifier != null) {
                        b.modifier(modifier);
                    }
                    return weighted(b);
                });
                case FILTER -> Boost.filter(WeaviateFilters.condition(required(filter, "filter")), this::weighted);
            };
        }

        private <B extends Boost.Builder<B>> B weighted(B builder) {
            return weight == null ? builder : builder.weight(weight.floatValue());
        }

        private <T> T required(T value, String name) {
            if (value == null) {
                throw new IllegalArgumentException("`" + name + "` is required for boost type " + type + ".");
            }
            return value;
        }

        private static String duration(String value, String name) {
            if (!DURATION.matcher(value).matches()) {
                throw new IllegalArgumentException("Boost `" + name + "` must be a duration such as 30d, 12h, 30m or 45s, got `" + value + "`.");
            }
            return value;
        }

        private static float number(String value, String name) {
            try {
                return Float.parseFloat(value);
            } catch (NumberFormatException e) {
                throw new IllegalArgumentException("Boost `" + name + "` must be a number, got `" + value + "`.");
            }
        }
    }

    public enum Type {
        TIME_DECAY,
        NUMERIC_DECAY,
        PROPERTY_VALUE,
        FILTER
    }
}
