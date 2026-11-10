package storage

import (
	"errors"
	"fmt"

	"github.com/lfhy/compactfs/conf"
	"github.com/lfhy/compactfs/fs/option"
)

// HistoryConfig validates the configured history retention and journal policy.
func (o *Profile) HistoryConfig() (option.HistoryConfig, error) {
	size, err := conf.ParseBytes(o.historyBytesText)
	if err != nil {
		return option.HistoryConfig{}, fmt.Errorf("history-max-bytes: %w", err)
	}
	journalBytes, err := conf.ParseBytes(o.historyJournalBytes)
	if err != nil {
		return option.HistoryConfig{}, fmt.Errorf("history-journal-bytes: %w", err)
	}
	if o.historyMode != "backend" && o.historyMode != "journal" {
		return option.HistoryConfig{}, errors.New("history-mode 必须 backend 或 journal")
	}
	if journalBytes < 1024 || journalBytes > 1<<30 {
		return option.HistoryConfig{}, errors.New("history-journal-bytes 必须 1KiB..1GiB")
	}
	if o.historyJournalCodec != "raw" && o.historyJournalCodec != "minlz" {
		return option.HistoryConfig{}, errors.New("history-journal-codec 必须 minlz 或 raw")
	}
	h := option.HistoryConfig{MaxVersions: o.historyVersions, MaxAge: o.historyAge, MaxBytes: size, Mode: o.historyMode, JournalBytes: journalBytes, JournalCodec: o.historyJournalCodec}
	if _, err := h.Normalize(); err != nil {
		return option.HistoryConfig{}, err
	}
	return h, nil
}
