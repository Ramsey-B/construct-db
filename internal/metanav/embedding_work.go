package metanav

import (
	"errors"
	"sort"
)

type EmbeddingJob struct {
	Tenant      string   `json:"tenant"`
	DocumentID  string   `json:"document_id"`
	DocumentIDs []string `json:"document_ids"`
	Digest      string   `json:"digest"`
	Model       string   `json:"model"`
	Priority    int      `json:"priority"`
	Text        string   `json:"text"`
}

type EmbeddingPlan struct {
	Upsert []EmbeddingJob `json:"upsert"`
	Delete []string       `json:"delete"`
}

type EmbeddingBatch struct {
	Jobs      []EmbeddingJob `json:"jobs"`
	Deferred  int            `json:"deferred"`
	TextBytes int            `json:"text_bytes"`
}

// BatchEmbeddingWork applies one provider-request admission budget. Deferred
// work remains ordered in the durable queue; a single oversized item is never
// split into altered semantic text.
func BatchEmbeddingWork(jobs []EmbeddingJob, maxDocuments, maxTextBytes int) (EmbeddingBatch, error) {
	var out EmbeddingBatch
	if maxDocuments < 1 || maxDocuments > 64 || maxTextBytes < 1 || maxTextBytes > 256<<10 {
		return out, errors.New("invalid embedding batch budget")
	}
	for _, job := range jobs {
		if job.Digest == "" || job.Model == "" || job.Tenant == "" || job.Text == "" {
			return EmbeddingBatch{}, errors.New("invalid embedding job")
		}
		if len(job.Text) > maxTextBytes {
			return EmbeddingBatch{}, errors.New("embedding job exceeds batch text budget")
		}
		if len(out.Jobs) == maxDocuments || out.TextBytes+len(job.Text) > maxTextBytes {
			out.Deferred++
			continue
		}
		out.Jobs = append(out.Jobs, job)
		out.TextBytes += len(job.Text)
	}
	return out, nil
}

// PlanEmbeddingWork is latest-state coalescing in pure form. Revisions and
// profiler changes do not schedule work when canonical semantic text is equal.
func PlanEmbeddingWork(previous, current []Document, model string) (EmbeddingPlan, error) {
	var out EmbeddingPlan
	if model == "" {
		return out, errors.New("embedding model required")
	}
	old := map[string]Document{}
	oldDigests := map[string]bool{}
	for _, d := range previous {
		if d.ID == "" {
			return out, errors.New("invalid previous document")
		}
		old[d.ID] = d
		if d.Semantic && d.Digest != "" {
			oldDigests[d.Tenant+"\x00"+d.Digest] = true
		}
	}
	now := map[string]Document{}
	jobs := map[string]*EmbeddingJob{}
	for _, d := range current {
		if d.ID == "" || d.Digest == "" {
			return out, errors.New("invalid current document")
		}
		now[d.ID] = d
		if !d.Semantic {
			continue
		}
		prior, exists := old[d.ID]
		if exists && prior.Semantic && prior.Digest == d.Digest {
			continue
		}
		key := d.Tenant + "\x00" + d.Digest
		if oldDigests[key] {
			continue
		}
		job := jobs[key]
		if job == nil {
			job = &EmbeddingJob{
				Tenant: d.Tenant, DocumentID: d.ID, Digest: d.Digest,
				Model: model, Priority: embeddingPriority(d.Kind), Text: d.Text,
			}
			jobs[key] = job
		}
		job.DocumentIDs = append(job.DocumentIDs, d.ID)
		if priority := embeddingPriority(d.Kind); priority < job.Priority {
			job.Priority = priority
			job.DocumentID = d.ID
		}
	}
	for id, d := range old {
		if d.Semantic {
			if replacement, exists := now[id]; !exists || !replacement.Semantic {
				out.Delete = append(out.Delete, id)
			}
		}
	}
	for _, job := range jobs {
		sort.Strings(job.DocumentIDs)
		job.DocumentID = job.DocumentIDs[0]
		out.Upsert = append(out.Upsert, *job)
	}
	sort.Slice(out.Upsert, func(i, j int) bool {
		if out.Upsert[i].Priority != out.Upsert[j].Priority {
			return out.Upsert[i].Priority < out.Upsert[j].Priority
		}
		return out.Upsert[i].DocumentID < out.Upsert[j].DocumentID
	})
	sort.Strings(out.Delete)
	return out, nil
}

func embeddingPriority(kind Kind) int {
	switch kind {
	case CollectionDocument:
		return 0
	case DescriptionDocument:
		return 1
	case StructuralDocument:
		return 2
	default:
		return 3
	}
}
