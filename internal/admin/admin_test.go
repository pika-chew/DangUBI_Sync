package admin

import (
	"errors"
	"testing"
)

const sub = "3f1c9a2e-5b7d-4e8f-a1c2-6d9e0f1a2b3c"

func TestParse_명령별_인자를_읽는다(t *testing.T) {
	cases := map[string]struct {
		args []string
		want Command
	}{
		"candidates 기본":    {[]string{"candidates"}, Command{Name: "candidates", Limit: 50}},
		"candidates limit": {[]string{"candidates", "--limit", "5"}, Command{Name: "candidates", Limit: 5}},
		"links":            {[]string{"links", "--sub", sub}, Command{Name: "links", Sub: sub, Limit: 50}},
		"link":             {[]string{"link", "--sub", sub, "--vehicle", " VIN-A "}, Command{Name: "link", Sub: sub, VehicleID: "VIN-A", Limit: 50}},
	}
	for name, c := range cases {
		got, err := Parse(c.args)
		if err != nil {
			t.Errorf("%s: %v", name, err)
			continue
		}
		if got != c.want {
			t.Errorf("%s: got %+v, want %+v", name, got, c.want)
		}
	}
}

func TestParse_잘못된_인자는_ErrUsage다(t *testing.T) {
	cases := map[string][]string{
		"명령 없음":        {},
		"모르는 명령":       {"unlink", "--sub", sub},
		"links sub 없음": {"links"},
		"sub uuid 아님":  {"links", "--sub", "user@example.com"},
		"link 차량 없음":   {"link", "--sub", sub},
		"모르는 플래그":      {"candidates", "--all"},
		"limit 0":      {"candidates", "--limit", "0"},
		"남는 인자":        {"links", "--sub", sub, "extra"},
	}
	for name, args := range cases {
		if _, err := Parse(args); !errors.Is(err, ErrUsage) {
			t.Errorf("%s: err = %v, want ErrUsage", name, err)
		}
	}
}
