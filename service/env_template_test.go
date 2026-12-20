package service

import "testing"

// R2: a synced server's env keeps `${VAR}` references as they are; expanding one must reach the machine's
// environment (or a value the user filled in), never the template itself.
func TestEnvTemplatesResolveFromPlainValuesAndTheMachine(t *testing.T) {
	t.Setenv("VTL_TEST_GITHUB_TOKEN", "tok-from-machine")
	env := map[string]string{
		"VTL_TEST_GITHUB_TOKEN": "${VTL_TEST_GITHUB_TOKEN}", // synced as is: same name as the variable it reads
		"API_KEY":               "filled-in-vantaloom",      // refilled by the user
		"AUTH":                  "Bearer ${API_KEY}",
	}
	cases := map[string]string{
		"${VTL_TEST_GITHUB_TOKEN}":          "tok-from-machine",
		"${env:VTL_TEST_GITHUB_TOKEN}":      "tok-from-machine",
		"Bearer ${API_KEY}":                 "Bearer filled-in-vantaloom",
		"${VTL_TEST_UNSET_VAR:-fallback-1}": "fallback-1",
		"${VTL_TEST_UNSET_VAR}":             "",
		"plain":                             "plain",
	}
	for in, want := range cases {
		if got := expandMCPVarReferencesWith(in, env); got != want {
			t.Errorf("expand(%q) = %q, want %q", in, got, want)
		}
	}
}
