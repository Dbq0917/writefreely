/*
 * Copyright © 2024 Musing Studio LLC.
 *
 * This file is part of WriteFreely.
 *
 * WriteFreely is free software: you can redistribute it and/or modify
 * it under the terms of the GNU Affero General Public License, included
 * in the LICENSE file in this source code package.
 */

package mailer

import (
	"fmt"
	netmail "net/mail"
	"strings"

	"github.com/mailgun/mailgun-go"
	"github.com/writeas/web-core/log"
	"github.com/writefreely/writefreely/config"
	mail "github.com/xhit/go-simple-mail/v2"
)

type (
	// Mailer holds configurations for the preferred mailing provider.
	Mailer struct {
		smtp    *mail.SMTPServer
		mailGun *mailgun.MailgunImpl
	}

	// Message holds the email contents and metadata for the preferred mailing provider.
	Message struct {
		mgMsg      *mailgun.Message
		smtpMsg    *SmtpMessage
		recipients []Recipient
	}

	SmtpMessage struct {
		from       string
		replyTo    string
		subject    string
		recipients []Recipient
		html       string
		text       string
	}

	Recipient struct {
		email string
		vars  map[string]string
	}

	// SendResult reports the outcome for one recipient.
	SendResult struct {
		Email string
		Vars  map[string]string
		Err   error
	}
)

// FormatAddress returns a correctly quoted and escaped "name <address>"
// string, per RFC 5322, for use as a From, To, or Reply-To header value.
// This ensures names containing special characters (like commas) don't
// break address parsing.
func FormatAddress(name, address string) string {
	return (&netmail.Address{Name: name, Address: address}).String()
}

// New creates a new Mailer from the instance's config.EmailCfg, returning an error if not properly configured.
func New(eCfg config.EmailCfg) (*Mailer, error) {
	m := &Mailer{}
	if eCfg.Domain != "" && eCfg.MailgunPrivate != "" {
		m.mailGun = mailgun.NewMailgun(eCfg.Domain, eCfg.MailgunPrivate)
		if eCfg.MailgunEurope {
			m.mailGun.SetAPIBase("https://api.eu.mailgun.net/v3")
		}
	} else if eCfg.Username != "" && eCfg.Password != "" && eCfg.Host != "" && eCfg.Port > 0 {
		m.smtp = mail.NewSMTPClient()
		m.smtp.Host = eCfg.Host
		m.smtp.Port = eCfg.Port
		m.smtp.Username = eCfg.Username
		m.smtp.Password = eCfg.Password
		if eCfg.EnableStartTLS {
			m.smtp.Encryption = mail.EncryptionSTARTTLS
		}
		// To allow sending multiple email
		m.smtp.KeepAlive = true
	} else {
		return nil, fmt.Errorf("no email provider is configured")
	}

	return m, nil
}

// NewMessage creates a new Message from the given parameters.
func (m *Mailer) NewMessage(from, subject, text string, to ...string) (*Message, error) {
	msg := &Message{recipients: make([]Recipient, 0, len(to))}
	for _, r := range to {
		msg.recipients = append(msg.recipients, Recipient{r, make(map[string]string)})
	}
	if m.mailGun != nil {
		msg.mgMsg = m.mailGun.NewMessage(from, subject, text, to...)
	} else if m.smtp != nil {
		msg.smtpMsg = &SmtpMessage{
			from:       from,
			replyTo:    "",
			subject:    subject,
			recipients: make([]Recipient, 0, len(to)),
			html:       "",
			text:       text,
		}
		for _, r := range to {
			msg.smtpMsg.recipients = append(msg.smtpMsg.recipients, Recipient{r, make(map[string]string)})
		}
	}
	return msg, nil
}

// SetHTML sets the body of the message.
func (m *Message) SetHTML(html string) {
	if m.smtpMsg != nil {
		m.smtpMsg.html = html
	} else if m.mgMsg != nil {
		m.mgMsg.SetHtml(html)
	}
}

func (m *Message) SetReplyTo(replyTo string) {
	if m.smtpMsg != nil {
		m.smtpMsg.replyTo = replyTo
	} else {
		m.mgMsg.SetReplyTo(replyTo)
	}
}

// AddTag attaches a tag to the Message for providers that support it.
func (m *Message) AddTag(tag string) {
	if m.mgMsg != nil {
		m.mgMsg.AddTag(tag)
	}
}

func (m *Message) AddRecipientAndVariables(r string, vars map[string]string) error {
	if m.smtpMsg != nil {
		m.recipients = append(m.recipients, Recipient{r, vars})
		m.smtpMsg.recipients = append(m.smtpMsg.recipients, Recipient{r, vars})
		return nil
	} else {
		varsInterfaces := make(map[string]interface{}, len(vars))
		for k, v := range vars {
			varsInterfaces[k] = v
		}
		err := m.mgMsg.AddRecipientAndVariables(r, varsInterfaces)
		if err != nil {
			return err
		}
		m.recipients = append(m.recipients, Recipient{r, vars})
		return nil
	}
}

// Send sends the given message via the preferred provider.
func (m *Mailer) Send(msg *Message) error {
	results := m.SendWithResults(msg)
	var sendErr error
	sent := false
	for _, result := range results {
		if result.Err == nil {
			sent = true
		} else {
			sendErr = result.Err
		}
	}
	if len(results) > 0 && !sent {
		return sendErr
	}
	return nil
}

// SendWithResults sends the given message and reports the outcome for each
// recipient when the provider supports it. SMTP delivery is attempted per
// recipient, so a failure for one address doesn't erase the result of another.
func (m *Mailer) SendWithResults(msg *Message) []SendResult {
	if m.smtp != nil {
		if msg.smtpMsg == nil {
			return nil
		}
		results := make([]SendResult, 0, len(msg.smtpMsg.recipients))
		client, err := m.smtp.Connect()
		if err != nil {
			for _, r := range msg.smtpMsg.recipients {
				results = append(results, SendResult{Email: r.email, Vars: r.vars, Err: err})
			}
			return results
		}
		for _, r := range msg.smtpMsg.recipients {
			customMsg := mail.NewMSG()
			customMsg.SetFrom(msg.smtpMsg.from)
			if msg.smtpMsg.replyTo != "" {
				customMsg.SetReplyTo(msg.smtpMsg.replyTo)
			}
			customMsg.SetSubject(msg.smtpMsg.subject)
			customMsg.AddTo(r.email)
			cText := msg.smtpMsg.text
			cHtml := msg.smtpMsg.html
			for v, value := range r.vars {
				placeHolder := fmt.Sprintf("%%recipient.%s%%", v)
				cText = strings.ReplaceAll(cText, placeHolder, value)
				cHtml = strings.ReplaceAll(cHtml, placeHolder, value)
			}
			customMsg.SetBody(mail.TextHTML, cHtml)
			customMsg.AddAlternative(mail.TextPlain, cText)
			e := customMsg.Error
			if e == nil {
				e = customMsg.Send(client)
			}
			if e != nil {
				log.Error("Unable to send email to %s: %v", r.email, e)
			}
			results = append(results, SendResult{Email: r.email, Vars: r.vars, Err: e})
		}
		return results
	} else if m.mailGun != nil {
		_, _, err := m.mailGun.Send(msg.mgMsg)
		results := make([]SendResult, 0, len(msg.recipients))
		for _, r := range msg.recipients {
			results = append(results, SendResult{Email: r.email, Vars: r.vars, Err: err})
		}
		return results
	}
	return nil
}
