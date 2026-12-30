package email

import (
	"crypto/tls"
	"net"
	"net/smtp"
	"os"
	"strings"

	"github.com/pkg/errors"
)

// osHostname returns the local hostname used as the default SMTP EHLO/HELO name.
// It is swappable in tests.
var osHostname = os.Hostname

func (o *Options) smtpHeloName() string {
	if name := strings.TrimSpace(o.SMTPHeloHostname); name != "" {
		return name
	}

	name, err := osHostname()
	if err != nil || name == "" || strings.EqualFold(name, "localhost") {
		return "kopia"
	}

	return name
}

// sendMail is like net/smtp.SendMail but sends a configurable EHLO/HELO name instead of "localhost".
func sendMail(addr string, heloName string, a smtp.Auth, from string, to []string, msg []byte) error {
	if err := validateSMTPLine(from); err != nil {
		return err
	}

	for _, recp := range to {
		if err := validateSMTPLine(recp); err != nil {
			return err
		}
	}

	c, err := smtp.Dial(addr)
	if err != nil {
		return errors.Wrap(err, "unable to dial SMTP server")
	}

	defer c.Close() //nolint:errcheck

	if err = c.Hello(heloName); err != nil {
		return errors.Wrap(err, "SMTP EHLO/HELO")
	}

	if ok, _ := c.Extension("STARTTLS"); ok {
		host, _, splitErr := net.SplitHostPort(addr)
		if splitErr != nil {
			host = addr
		}

		tlsConfig := &tls.Config{ServerName: host} //nolint:gosec // ServerName comes from user-provided SMTP server configuration.
		if err = c.StartTLS(tlsConfig); err != nil {
			return errors.Wrap(err, "SMTP STARTTLS")
		}
	}

	if a != nil {
		if ok, _ := c.Extension("AUTH"); !ok {
			return errors.New("smtp: server doesn't support AUTH")
		}

		if err = c.Auth(a); err != nil {
			return err //nolint:wrapcheck
		}
	}

	if err = c.Mail(from); err != nil {
		return errors.Wrap(err, "SMTP MAIL FROM")
	}

	for _, addr := range to {
		if err = c.Rcpt(addr); err != nil {
			return errors.Wrap(err, "SMTP RCPT TO")
		}
	}

	w, err := c.Data()
	if err != nil {
		return errors.Wrap(err, "SMTP DATA")
	}

	if _, err = w.Write(msg); err != nil {
		return errors.Wrap(err, "SMTP message body")
	}

	if err = w.Close(); err != nil {
		return errors.Wrap(err, "SMTP message body")
	}

	return c.Quit()
}

// validateSMTPLine is copied from net/smtp to validate envelope addresses.
func validateSMTPLine(line string) error {
	if strings.ContainsAny(line, "\n\r") {
		return errors.New("smtp: A line must not contain CR or LF")
	}

	return nil
}
