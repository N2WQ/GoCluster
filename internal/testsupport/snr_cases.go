// File role: Literal CSV report vectors shared by both historical parsers.
package testsupport

import "strconv"

// SNRConversionCase describes a native-int admission and rounding result.
type SNRConversionCase struct {
	Name   string
	Raw    string
	Accept bool
	Want   int64
}

// SNRConversionCases returns a fresh table for the target integer width.
func SNRConversionCases() []SNRConversionCase {
	cases := []SNRConversionCase{
		{"integer_zero", "0", true, 0},
		{"trimmed_zero", " 0 ", true, 0},
		{"negative_integer", "-12", true, -12},
		{"positive_integer", "12", true, 12},
		{"positive_below_half", "12.49", true, 12},
		{"positive_half", "12.5", true, 13},
		{"positive_above_half", "12.75", true, 13},
		{"negative_below_half", "-12.49", true, -11},
		{"negative_half", "-12.5", true, -12},
		{"negative_above_half", "-12.75", true, -12},
		{"positive_zero_half", "0.5", true, 1},
		{"negative_zero_half", "-0.5", true, 0},
		{"negative_zero_fraction", "-0.75", true, 0},
		{"negative_one_half", "-1.5", true, -1},
		{"scientific_notation", "1e1", true, 10},
		{"blank", "", false, 0},
		{"whitespace", "  ", false, 0},
		{"malformed", "bad", false, 0},
		{"unit_suffix", "12dB", false, 0},
		{"nan", "NaN", false, 0},
		{"positive_inf", "+Inf", false, 0},
		{"negative_inf", "-Inf", false, 0},
		{"positive_infinity", "Infinity", false, 0},
		{"negative_infinity", "-Infinity", false, 0},
		{"positive_float_overflow", "1e999", false, 0},
		{"negative_float_overflow", "-1e999", false, 0},
		{"positive_finite_outside_int", "1e100", false, 0},
		{"negative_finite_outside_int", "-1e100", false, 0},
	}
	// These expected values are literal boundary vectors, not outputs from a
	// float-to-int reference cast. Atoi must preserve exact integer endpoints.
	if strconv.IntSize == 32 {
		return append(cases,
			SNRConversionCase{"integer_max", "2147483647", true, 2147483647},
			SNRConversionCase{"integer_min", "-2147483648", true, -2147483648},
			SNRConversionCase{"float_upper_below", "2147483647.25", true, 2147483647},
			SNRConversionCase{"float_upper_equal", "2147483647.5", false, 0},
			SNRConversionCase{"float_upper_above", "2147483648.0", false, 0},
			SNRConversionCase{"float_lower_above", "-2147483648.25", true, -2147483647},
			SNRConversionCase{"float_lower_equal", "-2147483648.5", true, -2147483648},
			SNRConversionCase{"float_lower_fraction_below", "-2147483648.75", true, -2147483648},
			SNRConversionCase{"float_lower_truncation_valid", "-2147483649.25", true, -2147483648},
			SNRConversionCase{"float_lower_truncation_invalid", "-2147483649.5", false, 0},
		)
	}
	// At 2^63 the float64 spacing exceeds 0.5. The original text can round
	// onto the lower endpoint; admission applies to the float's truncated result.
	return append(cases,
		SNRConversionCase{"integer_max", "9223372036854775807", true, 9223372036854775807},
		SNRConversionCase{"integer_min", "-9223372036854775808", true, -9223372036854775808},
		SNRConversionCase{"float_upper_below", "9223372036854774784.0", true, 9223372036854774784},
		SNRConversionCase{"float_upper_equal", "9223372036854775808.0", false, 0},
		SNRConversionCase{"float_upper_above", "9223372036854777856.0", false, 0},
		SNRConversionCase{"integer_max_as_float", "9223372036854775807.0", false, 0},
		SNRConversionCase{"float_lower_above", "-9223372036854774784.0", true, -9223372036854774784},
		SNRConversionCase{"float_lower_equal", "-9223372036854775808.0", true, -9223372036854775808},
		SNRConversionCase{"float_lower_below", "-9223372036854777856.0", false, 0},
		SNRConversionCase{"integer_text_rounds_to_lower", "-9223372036854775809", true, -9223372036854775808},
	)
}
