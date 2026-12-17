package sourcesim

import (
	"encoding/json"
	"encoding/xml"
	"net/http"
	"strings"
)

func wantsXML(r *http.Request) bool {
	if r.URL.Query().Get("Version") == "" {
		return false
	}
	return !strings.Contains(strings.ToLower(r.Header.Get("Accept")), "json")
}

func (w *World) writeAWS(rw http.ResponseWriter, r *http.Request, body map[string]any) {
	if !wantsXML(r) {
		writeJSON(rw, http.StatusOK, body)
		return
	}
	action := r.URL.Query().Get("Action")
	xmlns := "http://ec2.amazonaws.com/doc/2016-11-15/"
	if strings.HasPrefix(action, "List") {
		xmlns = "https://iam.amazonaws.com/doc/2010-05-08/"
	}
	generic, _ := json.Marshal(body)
	var doc map[string]any
	_ = json.Unmarshal(generic, &doc)
	var b strings.Builder
	b.WriteString(xml.Header)
	b.WriteString("<" + action + "Response xmlns=\"" + xmlns + "\">")
	if strings.HasPrefix(action, "List") {
		b.WriteString("<" + action + "Result>")
		writeXMLValue(&b, doc, true)
		b.WriteString("</" + action + "Result><ResponseMetadata><RequestId>sim-request</RequestId></ResponseMetadata>")
	} else {
		b.WriteString("<requestId>sim-request</requestId>")
		writeXMLValue(&b, lowerKeys(doc), false)
	}
	b.WriteString("</" + action + "Response>")
	rw.Header().Set("Content-Type", "text/xml")
	rw.WriteHeader(http.StatusOK)
	_, _ = rw.Write([]byte(b.String()))
}

func writeAWSErrorXML(rw http.ResponseWriter, status int, code, message string) {
	var b strings.Builder
	b.WriteString(xml.Header)
	b.WriteString("<Response><Errors><Error><Code>")
	xmlEscape(&b, code)
	b.WriteString("</Code><Message>")
	xmlEscape(&b, message)
	b.WriteString("</Message></Error></Errors><RequestID>sim-request</RequestID></Response>")
	rw.Header().Set("Content-Type", "text/xml")
	rw.WriteHeader(status)
	_, _ = rw.Write([]byte(b.String()))
}

func lowerKeys(doc map[string]any) map[string]any {
	out := map[string]any{}
	for key, value := range doc {
		name := key
		if name != "" {
			name = strings.ToLower(name[:1]) + name[1:]
		}
		out[name] = lowerValue(value)
	}
	return out
}

func lowerValue(value any) any {
	switch typed := value.(type) {
	case map[string]any:
		return lowerKeys(typed)
	case []any:
		out := make([]any, len(typed))
		for i, item := range typed {
			out[i] = lowerValue(item)
		}
		return out
	default:
		return value
	}
}

func writeXMLValue(b *strings.Builder, value any, iam bool) {
	switch typed := value.(type) {
	case map[string]any:
		for key, child := range typed {
			array, ok := child.([]any)
			if !ok {
				b.WriteString("<" + key + ">")
				writeXMLValue(b, child, iam)
				b.WriteString("</" + key + ">")
				continue
			}
			wrapper := key
			if !iam {
				wrapper = ec2SetName(key)
			}
			item := "item"
			if iam {
				item = "member"
			}
			b.WriteString("<" + wrapper + ">")
			for _, one := range array {
				b.WriteString("<" + item + ">")
				writeXMLValue(b, one, iam)
				b.WriteString("</" + item + ">")
			}
			b.WriteString("</" + wrapper + ">")
		}
	default:
		xmlEscape(b, stringify(typed))
	}
}

func ec2SetName(key string) string {
	switch key {
	case "vpcs":
		return "vpcSet"
	case "reservations":
		return "reservationSet"
	case "instances":
		return "instancesSet"
	case "subnets":
		return "subnetSet"
	case "tags":
		return "tagSet"
	default:
		return key + "Set"
	}
}

func stringify(value any) string {
	raw, _ := json.Marshal(value)
	text := string(raw)
	if len(text) >= 2 && text[0] == '"' {
		var s string
		_ = json.Unmarshal(raw, &s)
		return s
	}
	return text
}

func xmlEscape(b *strings.Builder, text string) {
	_ = xml.EscapeText(b, []byte(text))
}
