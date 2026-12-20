package eventfilter

import (
	"cmp"
	"strings"
)

// maxExponentGap is past every distance the digits of a number can make up for: a number is at most
// as long as the document it came in.
const maxExponentGap = 1 << 40

// decimal is a number as a document spells it. Its value is 0.d1d2d3... * 10^(point + exponent), where
// the digits start at the first that is not zero. It is never expanded: 1e999999999 is ten bytes of
// text and a billion digits.
type decimal struct {
	negative bool
	// digits are the digits from the first one that is not zero on, with the decimal point among them
	// where the document has it. It is empty for zero.
	digits string
	point  int64
	// exponent has no sign and no leading zeros.
	exponent         string
	negativeExponent bool
}

// compareNumbers compares two JSON numbers by value, whatever their size. It reports false when one of
// them is not a JSON number. The cost grows with the length of the two texts and not with the size of
// the numbers, and it allocates nothing.
func compareNumbers(a, b string) (order int, ok bool) {
	left, leftOK := parseDecimal(a)
	right, rightOK := parseDecimal(b)
	if !leftOK || !rightOK {
		return 0, false
	}
	if left.sign() != right.sign() {
		return cmp.Compare(left.sign(), right.sign()), true
	}
	return left.sign() * compareSize(&left, &right), true
}

// compareSize compares two numbers without their signs.
func compareSize(a, b *decimal) int {
	if gap := exponentGap(a, b) + a.point - b.point; gap != 0 {
		return cmp.Compare(gap, 0)
	}
	left, right := a.digits, b.digits
	for left != "" || right != "" {
		var l, r byte
		l, left = nextDigit(left)
		r, right = nextDigit(right)
		if l != r {
			return cmp.Compare(l, r)
		}
	}
	return 0
}

// exponentGap is the exponent of a less that of b, or a number past maxExponentGap when it is larger.
func exponentGap(a, b *decimal) int64 {
	var gap int64
	for left := max(len(a.exponent), len(b.exponent)); left > 0; left-- {
		gap = gap*10 + a.exponentDigit(left) - b.exponentDigit(left)
		// The digits left cannot bring it back.
		if gap > maxExponentGap || gap < -maxExponentGap {
			return gap
		}
	}
	return gap
}

// exponentDigit is the digit of the exponent that has left-1 others after it, with the sign of the exponent.
func (d *decimal) exponentDigit(left int) int64 {
	if left > len(d.exponent) {
		return 0
	}
	digit := int64(d.exponent[len(d.exponent)-left] - '0')
	if d.negativeExponent {
		return -digit
	}
	return digit
}

func (d *decimal) sign() int {
	switch {
	case d.digits == "":
		return 0
	case d.negative:
		return -1
	default:
		return 1
	}
}

// nextDigit takes the next digit off digits, a zero when none is left.
func nextDigit(digits string) (digit byte, rest string) {
	digits = strings.TrimPrefix(digits, ".")
	if digits == "" {
		return '0', ""
	}
	return digits[0], digits[1:]
}

// parseDecimal reads a JSON number. It reports false for any other text.
func parseDecimal(text string) (decimal, bool) {
	var d decimal
	text, d.negative = strings.CutPrefix(text, "-")
	start := text
	whole, text := cutDigits(text)
	if whole == "" || (len(whole) > 1 && whole[0] == '0') {
		return d, false
	}
	var fraction string
	if after, found := strings.CutPrefix(text, "."); found {
		if fraction, text = cutDigits(after); fraction == "" {
			return d, false
		}
	}
	mantissa := start[:len(start)-len(text)]
	if !d.readExponent(text) {
		return d, false
	}
	if whole != "0" {
		d.digits, d.point = mantissa, int64(len(whole))
		return d, true
	}
	d.digits = strings.TrimLeft(fraction, "0")
	d.point = int64(len(d.digits) - len(fraction))
	return d, true
}

// readExponent reads what follows the digits of a number: nothing, or an exponent.
func (d *decimal) readExponent(text string) bool {
	if text == "" {
		return true
	}
	if text[0] != 'e' && text[0] != 'E' {
		return false
	}
	text = text[1:]
	if text != "" && (text[0] == '+' || text[0] == '-') {
		d.negativeExponent = text[0] == '-'
		text = text[1:]
	}
	exponent, rest := cutDigits(text)
	d.exponent = strings.TrimLeft(exponent, "0")
	return exponent != "" && rest == ""
}

// cutDigits splits text after the digits it starts with.
func cutDigits(text string) (digits, rest string) {
	end := 0
	for end < len(text) && text[end] >= '0' && text[end] <= '9' {
		end++
	}
	return text[:end], text[end:]
}
