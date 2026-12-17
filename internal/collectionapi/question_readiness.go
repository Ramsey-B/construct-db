package collectionapi

import (
	"context"
	"errors"
	"fmt"

	"jsonstorage/internal/jsonprofile"
)

func (s *Server) readyQuestionSchema(ctx context.Context, c jsonprofile.Collection, after []After) (Schema, error) {
	return publishedQuestionSchema(ctx, s.catalog, c, after)
}

func publishedQuestionSchema(ctx context.Context, catalog Catalog, c jsonprofile.Collection, after []After) (Schema, error) {
	if err := ctx.Err(); err != nil {
		return Schema{}, err
	}
	if published, ok := catalog.(PublishedCatalog); ok {
		return published.PublishedSchema(ctx, c)
	}
	// Compatibility for adapters without a published-metadata port. Never poll.
	// Only explicitly identified, complete published evidence can be used.
	g, err := catalog.Schema(ctx, c, after)
	if err == nil && g.State == "stale" && g.Complete && g.Generation > 0 && g.CatalogSource != "" {
		g.State, g.Source = "ready", g.CatalogSource
	}
	return g, err
}

// Only a proven forward publication between metadata reads can replay this
// check. Never retry a generic conflict (meaning/revocation/drift/coverage).
var errQuestionPublicationRace = fmt.Errorf("question metadata publication advanced: %w", ErrConflict)

func retryQuestionPublication(ctx context.Context, check func() error) error {
	var err error
	for i := 0; i < 3; i++ {
		if err = ctx.Err(); err != nil {
			return err
		}
		err = check()
		if !errors.Is(err, errQuestionPublicationRace) {
			return err
		}
	}
	return err
}
