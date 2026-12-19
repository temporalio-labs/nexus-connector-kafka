package kafka

import (
	"bytes"
	"fmt"
	"strings"
	"testing"

	"github.com/stretchr/testify/require"
)

// A key, value or header is shown cut to maxShown bytes, at the start of a character, saying how
// long it is; one that isn't UTF-8 as base64, cut the same way.
func TestText_CutsLongValues(t *testing.T) {
	require.Equal(t, "short", text([]byte("short")))
	require.Equal(t, strings.Repeat("a", maxShown), text([]byte(strings.Repeat("a", maxShown))))
	long := strings.Repeat("a", maxShown-1) + "é" + strings.Repeat("b", 5<<20)
	require.Equal(t, strings.Repeat("a", maxShown-1)+fmt.Sprintf("... (%d bytes in all)", len(long)), text([]byte(long)))
	bin := bytes.Repeat([]byte{0xff}, 5<<20)
	got := text(bin)
	require.True(t, strings.HasPrefix(got, "(base64) /////"))
	require.True(t, strings.HasSuffix(got, fmt.Sprintf("... (%d bytes in all)", len(bin))))
	require.Less(t, len(got), maxShown+50)
}
