package collectionapi

import (
	"context"
	"errors"
	"testing"
)

func TestFollowUpLiteralFieldLookAhead(t *testing.T) {
	for _, name := range []string{"complete", "miss", "partial", "changed", "too-many", "plain-prose"} {
		t.Run(name, func(t *testing.T) {
			port, _ := questionFixture(t)
			s := &Server{catalog: port}
			in := QuestionRequest{Question: "Filter matching zMembers by active", Scope: []QuestionScope{{Collection: "things"}}, FollowUp: &QuestionFollowUp{DataPolicy: "current"}}
			p := &preparedQuestion{schemas: map[string]Schema{"things": {Generation: 7, Source: "private-snapshot", Complete: true}}}
			want := 1
			var wantErr error
			switch name {
			case "miss":
				port.page.Fields = nil
				want = 0
			case "partial":
				port.page.NextPath = "more"
				want = 0
			case "changed":
				port.page.Source = "other-source"
				want = 0
				wantErr = ErrConflict
			case "too-many":
				in.Question = "zOne zTwo zThree zFour zFive"
				want = 0
			case "plain-prose":
				in.Question = "Filter matching members by active"
				want = 0
			}
			got, err := s.followUpLiteralFields(context.Background(), "tenant", in, p)
			if !errors.Is(err, wantErr) || len(got) != want {
				t.Fatal(got, err)
			}
			if want == 1 && (got[0].Collection != "things" || got[0].Text != "zMembers") {
				t.Fatal(got)
			}
		})
	}
}
