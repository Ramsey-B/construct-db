package lakecontract

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"testing"
)

func TestVolumeTrafficSchedules(t *testing.T) {
	for _, tc := range []struct {
		options        volumeQualification
		count, spacing int
	}{
		{volumeQualification{}, 4, 2},
		{volumeQualification{layoutLoad: true}, 2, 6},
		{volumeQualification{layoutLoad: true, nineReadLoad: true}, 3, 4},
	} {
		count, spacing := volumeTrafficSchedule(tc.options)
		if count != tc.count || spacing != tc.spacing || 1+(count-1)*spacing >= 11 {
			t.Fatalf("schedule %d/%d", count, spacing)
		}
	}
	t.Run("reject missing layout oracles", func(t *testing.T) {
		defer func() {
			if recover() == nil {
				t.Fatal("accepted ungraded schedule")
			}
		}()
		volumeTrafficSchedule(volumeQualification{nineReadLoad: true})
	})
}

func TestVolumeReplayTimeoutClassification(t *testing.T) {
	for _, tc := range []struct {
		err     error
		timeout bool
	}{
		{nil, false},
		{context.Canceled, false},
		{errors.New("invalid replay"), false},
		{&volumeReplayHTTPError{500, []byte("unavailable")}, false},
		{&volumeReplayHTTPError{504, []byte("deadline")}, true},
		{fmt.Errorf("wrapped: %w", &volumeReplayHTTPError{504, nil}), true},
		{&url.Error{Op: "POST", URL: "http://fixture", Err: context.DeadlineExceeded}, true},
	} {
		if got := volumeReplayTimeout(tc.err); got != tc.timeout {
			t.Fatalf("%v: %v", tc.err, got)
		}
	}
}
