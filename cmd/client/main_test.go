package main

import (
	"testing"
	"time"
)

func TestParseLearnerCommands(t *testing.T) {
	for _, test := range []struct {
		name  string
		args  []string
		want  time.Duration
		valid bool
	}{
		{"default", []string{"node4"}, 30 * time.Second, true},
		{"overall deadline above server cap is not clamped", []string{"node4", "--timeout", "45s"}, 45 * time.Second, true},
		{"equals", []string{"node4", "--timeout=250ms"}, 250 * time.Millisecond, true},
		{"missing ID", nil, 0, false},
		{"blank ID", []string{" "}, 0, false},
		{"flag before ID", []string{"--timeout", "1s", "node4"}, 0, false},
		{"missing timeout", []string{"node4", "--timeout"}, 0, false},
		{"invalid duration", []string{"node4", "--timeout", "soon"}, 0, false},
		{"zero", []string{"node4", "--timeout", "0s"}, 0, false},
		{"negative", []string{"node4", "--timeout=-1s"}, 0, false},
		{"extra argument", []string{"node4", "extra"}, 0, false},
		{"unknown flag", []string{"node4", "--other"}, 0, false},
	} {
		t.Run(test.name, func(t *testing.T) {
			id, timeout, err := parseLearnerCommand(test.args, "WAIT-LEARNER")
			if (err == nil) != test.valid {
				t.Fatalf("parseLearnerCommand() error = %v, valid = %t", err, test.valid)
			}
			if test.valid && (id != "node4" || timeout != test.want) {
				t.Fatalf("got (%q, %s), want (node4, %s)", id, timeout, test.want)
			}
		})
	}
}

func TestValidateLearnerCommands(t *testing.T) {
	for _, command := range []string{"wait-learner", "WAIT-LEARNER", "Wait-Learner", "promote-learner", "PROMOTE-LEARNER", "Promote-Learner"} {
		if err := validateCommand([]string{command, "node4", "--timeout", "30s"}); err != nil {
			t.Fatal(err)
		}
		if err := validateCommand([]string{command, "node4", "--timeout", "0s"}); err == nil {
			t.Fatal("accepted nonpositive timeout")
		}
		if err := validateCommand([]string{command, "node4"}); err != nil {
			t.Fatalf("accepted default timeout for %s: %v", command, err)
		}
	}
}

// The admin token goes only with admin commands: the client port is
// plaintext, so KV traffic must not carry it (#23).
func TestOnlyAdminCommandsCarryTheToken(t *testing.T) {
	for command, admin := range map[string]bool{
		"get": false, "PUT": false, "DELETE": false, "STATUS": false,
		"members": true, "ADD-LEARNER": true, "WAIT-LEARNER": true, "PROMOTE-LEARNER": true, "remove-member": true,
	} {
		if got := isAdminCommand(command); got != admin {
			t.Errorf("isAdminCommand(%q) = %t, want %t", command, got, admin)
		}
	}
}
