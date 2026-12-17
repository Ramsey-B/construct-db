package lakerecords

import (
	"context"
	"encoding/hex"
	"encoding/json"
	"os"
	"strings"
	"testing"
	"time"

	"jsonstorage/internal/execution/trino"
	"jsonstorage/internal/queryspec"
)

// Independent old wire encoder: changing the optimization must not re-sign or
// reinterpret any existing object. Keep this only as a compatibility oracle.
func projectionProofOracle(q *querySQL, p scalarProjection, typed bool) string {
	wire, _ := json.Marshal(p)
	domain, value := "", p.Alias
	if typed {
		domain = "domain:=" + q.param(queryspec.TypedArtifactVersion) + ","
		value += "_t"
	}
	return "sha256(to_json(struct_pack(" + domain + "field:=" + q.param(string(wire)) + ",tenant:=tenant_id,collection:=collection_id,id:=record_id,revision:=revision,operation:=operation_id,digest:=content_hash,state:=" + p.Alias + "_s,value:=" + value + ")))"
}

// Read-only cross-dialect check: expected hashes come from the old DuckDB
// encoder, not the new shared prefix or a newly re-signed artifact.
func TestProjectionProofTrinoConstantParity(t *testing.T) {
	endpoint := os.Getenv("TRINO_SUMMARY_TEST_ENDPOINT")
	if endpoint == "" {
		t.Skip("local Trino required")
	}
	ctx, cancel := context.WithTimeout(context.Background(), 90*time.Second)
	defer cancel()
	client, err := trino.New(endpoint)
	if err != nil {
		t.Fatal(err)
	}
	db := stageTestDB(t)
	odd := "雪😀<>\"\\\n\x00\x1f\u2028\u2029 literal \\uD83D\\uDE00"
	hexText := hex.EncodeToString([]byte(odd))
	duckString := "decode(from_hex('" + hexText + "'))"
	trinoString := "from_utf8(from_hex('" + hexText + "'))"
	for _, kind := range []string{"string", "integer", "boolean", subtreeProjectionType} {
		t.Run(kind, func(t *testing.T) {
			p := scalarProjection{Alias: "p_0001", Path: []string{"雪😀<>\"\\\n\u2028\u2029"}, Type: kind}
			duckValue, trinoValue, alias := duckString, trinoString, p.Alias
			switch kind {
			case "integer":
				duckValue = "'-9223372036854775808'::BIGINT"
				trinoValue = "BIGINT '-9223372036854775808'"
			case "boolean":
				duckValue = "true"
				trinoValue = "true"
			case subtreeProjectionType:
				p.Path = []string{}
				p.Fields = []QueryField{{Array: []string{"a😀"}, Path: []string{"雪<>\"\\\n\u2028"}, Type: "string"}}
				alias += "_t"
				duckValue = "struct_pack(ordinal:=0::BIGINT,a0:=struct_pack(s:=4::INTEGER,items:=[struct_pack(ordinal:=0::BIGINT,f0_v:=" + duckString + ",f0_s:=4::INTEGER)]))"
				trinoValue = "CAST(ROW(BIGINT '0',ROW(4,ARRAY[ROW(BIGINT '0'," + trinoString + ",4)])) AS ROW(ordinal BIGINT,a0 ROW(s INTEGER,items ARRAY(ROW(ordinal BIGINT,f0_v VARCHAR,f0_s INTEGER)))))"
			}
			var tuples []string
			for _, state := range []string{"NULL", "0", "1", "2", "3", "4"} {
				for _, absent := range []string{"false", "true"} {
					q := querySQL{}
					expression := projectionProofOracle(&q, p, kind == subtreeProjectionType)
					source := "(SELECT " + duckString + " tenant_id,'collection' collection_id,'id' record_id,9007199254740993::BIGINT revision,'op' operation_id,'digest' content_hash," + state + "::INTEGER p_0001_s,CASE WHEN " + absent + " THEN NULL ELSE " + duckValue + " END " + alias + ")"
					var expected string
					if err := db.QueryRowContext(ctx, "SELECT "+expression+" FROM "+source, q.args...).Scan(&expected); err != nil {
						t.Fatal(err)
					}
					tuples = append(tuples, "(CAST("+state+" AS INTEGER),"+absent+",'"+expected+"')")
				}
			}
			proof, err := trino.ProjectionArtifactProof([]scalarProjection{p}, 0)
			if err != nil {
				t.Fatal(err)
			}
			source := "(SELECT " + trinoString + " tenant_id,'collection' collection_id,'id' record_id,BIGINT '9007199254740993' revision,'op' operation_id,'digest' content_hash,p_0001_s,CASE WHEN absent THEN NULL ELSE " + trinoValue + " END " + alias + ",expected FROM (VALUES " + strings.Join(tuples, ",") + ") cases(p_0001_s,absent,expected))"
			result, err := client.Query(ctx, "SELECT count(*),count_if("+proof+" IS DISTINCT FROM expected) FROM "+source)
			if err != nil || len(result.Rows) != 1 || string(result.Rows[0][0]) != "12" || string(result.Rows[0][1]) != "0" {
				t.Fatal("old DuckDB/new Trino proof mismatch", result, err)
			}
		})
	}
}

func TestProjectionProofConstantParity(t *testing.T) {
	db := stageTestDB(t)
	odd := "雪😀<>\"\\\n\x00\x1f\u2028\u2029 literal \\uD83D\\uDE00"
	oddSQL := "decode(from_hex('" + hex.EncodeToString([]byte(odd)) + "'))"
	for _, kind := range []string{"string", "integer", "boolean", subtreeProjectionType} {
		t.Run(kind, func(t *testing.T) {
			p := scalarProjection{Alias: "p_0001", Path: []string{odd}, Type: kind}
			value, alias := "NULL::VARCHAR", "p_0001"
			switch kind {
			case "string":
				value = oddSQL
			case "integer":
				value = "'-9223372036854775808'::BIGINT"
			case "boolean":
				value = "true"
			case subtreeProjectionType:
				p.Path = []string{}
				p.Fields = []QueryField{{Array: []string{odd}, Path: []string{odd}, Type: "string"}}
				alias += "_t"
				value = "struct_pack(ordinal:=0::BIGINT,a0:=struct_pack(s:=4::INTEGER,items:=[struct_pack(ordinal:=0::BIGINT,f0_v:=" + oddSQL + ",f0_s:=4::INTEGER)]))"
			}
			for _, state := range []string{"NULL", "0", "1", "2", "3", "4"} {
				for _, nullable := range []bool{false, true} {
					v := value
					if nullable {
						v = "CASE WHEN false THEN " + value + " END"
					}
					q := querySQL{}
					// Exercise the shared prefix against the old encoder. DuckDB's
					// production proof stays monolithic: splitting did not improve it.
					got := "sha256(" + q.param(queryspec.ProjectionProofPrefix(p, kind == subtreeProjectionType)) + "||substr(to_json(struct_pack(tenant:=tenant_id,collection:=collection_id,id:=record_id,revision:=revision,operation:=operation_id,digest:=content_hash,state:=p_0001_s,value:=" + alias + ")),2))"
					want := projectionProofOracle(&q, p, kind == subtreeProjectionType)
					source := "(SELECT " + oddSQL + " tenant_id,'collection' collection_id,'id' record_id,9007199254740993::BIGINT revision,'op' operation_id," + bulkSQLLiteral(strings.Repeat("a", 64)) + " content_hash," + state + "::INTEGER p_0001_s," + v + " " + alias + ")"
					var same bool
					if err := db.QueryRow("SELECT "+got+" IS NOT DISTINCT FROM "+want+" FROM "+source, q.args...).Scan(&same); err != nil || !same {
						t.Fatal("proof bytes changed", state, nullable, same, err)
					}
				}
			}
		})
	}
}
