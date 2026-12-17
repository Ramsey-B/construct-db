package queryspec

import (
	"crypto/sha256"
	"encoding/hex"
	"strconv"
)

// A manifest is an ordered, complete set of immutable source-unit outputs.
// Prefixes bind membership to the raw source and layout without an inline file
// list in query pins/cursors. Physical scalar-v1/typed-v2 encodings are unchanged.
type ArtifactFile struct {
	UnitID, UnitVersion, Location string
	RowCount                      int64
}

func artifactDigest(text string) string {
	h := sha256.Sum256([]byte(text))
	return hex.EncodeToString(h[:])
}

func ArtifactFilesSeed(a ScalarArtifact) string {
	return artifactDigest("projection-files-v1\n" + a.Version + "\n" + a.TableUUID + "\n" + strconv.FormatInt(a.SnapshotID, 10) + "\n" + a.LayoutHash)
}

func ArtifactFilesPrefix(previous string, f ArtifactFile) string {
	return artifactDigest(previous + "\n" + f.UnitID + "\n" + f.UnitVersion + "\n" + f.Location + "\n" + strconv.FormatInt(f.RowCount, 10))
}
