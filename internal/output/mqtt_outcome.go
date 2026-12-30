package output

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"

	"github.com/eclipse/paho.golang/packets"

	"github.com/getlaraplate/laraedge/internal/mqttconn"
)

// errNoConnack marks a connection that was open and ended, or carried
// something else, before a CONNACK.
var errNoConnack = errors.New("no CONNACK")

// connackOutcome is the outcome of a CONNACK that refuses the connection with
// code. A code below 0x80 is one of MQTT 3.1.1.
func connackOutcome(code byte) Outcome {
	kind, text := Retry, "the broker refused the connection"
	switch code {
	case packets.ConnackBadUsernameOrPassword:
		kind, text = Suspend, "the broker refused the user name or password"
	case packets.ConnackNotAuthorized:
		kind, text = Suspend, "the broker does not authorize this client"
	case packets.ConnackBanned:
		kind, text = Suspend, "the broker has banned this client"
	case packets.ConnackBadAuthenticationMethod:
		kind, text = Suspend, "the broker wants another authentication method"
	case packets.ConnackUnsupportedProtocolVersion:
		text = "the broker may not support MQTT 5"
	default:
		if code < 0x80 {
			text = "the broker may not support MQTT 5"
		}
	}

	return Outcome{Kind: kind, Reason: fmt.Sprintf("CONNACK 0x%02X: %s", code, text)}
}

// connectErrorOutcome is the outcome of a connection that failed with err and
// without a CONNACK; clientCert says that a client certificate is configured.
// Under TLS 1.3 a broker refuses that certificate after the handshake, which
// looks like a broker that hangs up on the CONNECT, so the reason names both.
func connectErrorOutcome(err error, clientCert bool) Outcome {
	var op *net.OpError

	reason := ""
	switch {
	case mqttconn.IsVerificationError(err):
		return Outcome{Kind: Retry, Reason: "the certificate of the broker cannot be verified; check config.tls.ca_file and config.tls.server_name"}
	case errors.Is(err, context.DeadlineExceeded) || errors.Is(err, os.ErrDeadlineExceeded):
		return Outcome{Kind: Retry, Reason: "no answer from the broker within the time limit"}
	case errors.Is(err, errNoConnack):
		reason = "the connection ended before a CONNACK: the broker may not support MQTT 5"
	case errors.As(err, &op) && op.Op == "dial":
		return Outcome{Kind: Retry, Reason: "network error: " + err.Error()}
	default:
		reason = "network error: " + err.Error()
	}

	if clientCert {
		reason += ", or it may have refused the client certificate"
	}

	return Outcome{Kind: Retry, Reason: reason}
}
