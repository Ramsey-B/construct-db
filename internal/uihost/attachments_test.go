package uihost

import (
	"bytes"
	"context"
	"image"
	"image/color"
	"image/png"
	"strings"
	"testing"
)

func TestAttachmentValidationAndSafeExtracts(t *testing.T) {
	for _, test := range []struct {
		name string
		raw  []byte
	}{
		{"fake.png", []byte("not an image")}, {"macro.xlsm", []byte("macro")}, {"binary.txt", []byte{0, 1, 2}}, {"bad.json", []byte("{broken")}, {"empty.csv", nil},
	} {
		if _, _, _, err := prepareAttachment(context.Background(), test.name, test.raw); err == nil {
			t.Fatalf("accepted %s", test.name)
		}
	}
	raw, kind, text, err := prepareAttachment(t.Context(), "table.csv", []byte("name,budget\nresearch,42\n"))
	if err != nil || !strings.HasPrefix(kind, "text/plain") || text != string(raw) {
		t.Fatal("CSV cells were changed")
	}
	_, _, text, err = prepareAttachment(t.Context(), "notes.html", []byte("<h1>Budget</h1><script>steal()</script><style>hide()</style><p>42</p>"))
	if err != nil || strings.Contains(text, "steal") || strings.Contains(text, "hide") || !strings.Contains(text, "42") {
		t.Fatalf("unsafe HTML extraction: %q %v", text, err)
	}
	_, _, text, err = prepareAttachment(t.Context(), "long.md", []byte(strings.Repeat("a", maxExtractBytes+100)))
	if err != nil || !strings.Contains(text, "[Extract truncated]") || len(text) > maxExtractBytes+100 {
		t.Fatal("extract bound is not explicit")
	}
}

func TestAttachmentImagesAreDecodedAndReencoded(t *testing.T) {
	source := image.NewRGBA(image.Rect(0, 0, 2, 2))
	source.Set(0, 0, color.RGBA{R: 255, A: 255})
	var data bytes.Buffer
	if err := png.Encode(&data, source); err != nil {
		t.Fatal(err)
	}
	raw, kind, extract, err := prepareAttachment(t.Context(), "image.png", append(data.Bytes(), []byte("untrusted trailing metadata")...))
	if err != nil || kind != "image/png" || extract != "" || bytes.Contains(raw, []byte("untrusted trailing")) {
		t.Fatal("image was not normalized")
	}
	decoded, _, err := image.Decode(bytes.NewReader(raw))
	if err != nil || decoded.Bounds() != source.Bounds() {
		t.Fatal("image pixels could not be decoded")
	}
}
