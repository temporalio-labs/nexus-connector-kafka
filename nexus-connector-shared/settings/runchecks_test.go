package settings

import (
	"errors"
	"testing"

	"github.com/stretchr/testify/require"
)

// RunChecks runs every check, so one problem doesn't hide another, and returns no warnings.
func TestRunChecks(t *testing.T) {
	ok := func(Env) error { return nil }
	verify := RunChecks(
		func(Env) error { return errors.New("A and B are both set") },
		ok,
		func(env Env) error { c, _ := env.LookupEnv("C"); return errors.New("C is " + c) },
	)
	warnings, err := verify(nil, Map{"C": "x"})
	require.Empty(t, warnings)
	require.EqualError(t, err, "A and B are both set\nC is x")

	_, err = RunChecks(ok)(nil, Map{})
	require.NoError(t, err)
}
