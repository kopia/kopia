package email

import (
	"fmt"
	"os"
	"strings"
	"testing"
	"time"

	smtpmock "github.com/mocktools/go-smtp-mock/v2"
	"github.com/stretchr/testify/require"

	"github.com/kopia/kopia/internal/testlogging"
	"github.com/kopia/kopia/notification/sender"
)

func TestSMTPHeloName(t *testing.T) {
	t.Run("explicit hostname", func(t *testing.T) {
		o := &Options{SMTPHeloHostname: "  mail.example.com "}
		require.Equal(t, "mail.example.com", o.smtpHeloName())
	})

	t.Run("falls back to os hostname", func(t *testing.T) {
		hostname, err := os.Hostname()
		require.NoError(t, err)

		o := &Options{}
		got := o.smtpHeloName()

		if hostname != "" && !strings.EqualFold(hostname, "localhost") {
			require.Equal(t, hostname, got)
		} else {
			require.Equal(t, "kopia", got)
		}
	})

	t.Run("explicit localhost is honored", func(t *testing.T) {
		o := &Options{SMTPHeloHostname: "localhost"}
		require.Equal(t, "localhost", o.smtpHeloName())
	})
}

func TestSendMailSMTPHeloHostnameRejectsLocalhost(t *testing.T) {
	ctx := testlogging.Context(t)

	orig := osHostname
	t.Cleanup(func() { osHostname = orig })
	osHostname = func() (string, error) { return "backup-server.example.com", nil }

	srv := smtpmock.New(smtpmock.ConfigurationAttr{
		BlacklistedHeloDomains: []string{"localhost"},
	})

	require.NoError(t, srv.Start())
	defer srv.Stop()

	p, err := sender.GetSender(ctx, "my-profile", "email", &Options{
		SMTPServer: "localhost",
		SMTPPort:   srv.PortNumber(),
		From:       "some-user@example.com",
		To:         "another-user@example.com",
	})
	require.NoError(t, err)

	require.NoError(t, p.Send(ctx, &sender.Message{Subject: "Test", Body: "test"}))

	require.Eventually(t, func() bool {
		return len(srv.Messages()) == 1
	}, 10*time.Second, time.Second)

	msg := srv.Messages()[0]
	require.Contains(t, msg.HeloRequest(), "backup-server.example.com")
	require.NotContains(t, strings.ToLower(msg.HeloRequest()), "ehlo localhost")
}

func TestSendMailLocalhostHeloRejectedWhenBlacklisted(t *testing.T) {
	srv := smtpmock.New(smtpmock.ConfigurationAttr{
		BlacklistedHeloDomains: []string{"localhost"},
	})

	require.NoError(t, srv.Start())
	defer srv.Stop()

	err := sendMail(
		fmt.Sprintf("localhost:%d", srv.PortNumber()),
		"localhost",
		nil,
		"some-user@example.com",
		[]string{"another-user@example.com"},
		[]byte("Subject: Test\r\n\r\ntest\r\n"),
	)
	require.Error(t, err)
}
