package settings

import "errors"

// RunChecks is a runner.Program's VerifyConfigurationValues made of checks across variables, such
// as "set A or B, not both": it runs every check and returns every problem they find, one per line,
// and no warnings.
func RunChecks(checks ...func(Env) error) func(*Values, Env) ([]string, error) {
	return func(_ *Values, env Env) ([]string, error) {
		errs := make([]error, 0, len(checks))
		for _, check := range checks {
			errs = append(errs, check(env))
		}
		return nil, errors.Join(errs...)
	}
}
