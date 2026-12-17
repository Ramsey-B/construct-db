package collectionapi

// A dense inspection stages only the active detail page's schemas. Every other
// edge remains in the directory and every candidate stays selectable. This does
// not infer query scope from a lexical score or suppress tied alternatives.
func discoveryWorkingSetFocus(known map[string]int64, meta discoveryContext, ceiling int) (map[string]int64, bool) {
	view := discoveryInspectionView(meta)
	return discoveryPreparationFocus(known, view.Inspections, ceiling)
}

// A retrieved catalog is not a query scope. When it is too broad for useful
// whole-schema preparation, stage the most recently inspected neighborhood.
// ALL candidates remain in discovery and its action grammar. This only chooses
// which schemas to prefetch; the model must still choose scope and relationships.
func discoveryPreparationFocus(known map[string]int64, inspections []discoveryInspection, ceiling int) (map[string]int64, bool) {
	if len(known) <= ceiling || len(inspections) == 0 {
		return known, false
	}
	last := inspections[len(inspections)-1]
	focus := map[string]int64{}
	add := func(id string) {
		if generation := known[id]; generation > 0 {
			focus[id] = generation
		}
	}
	add(last.Collection)
	for _, relation := range last.Relations {
		add(relation.Definition.Left.Collection)
		add(relation.Definition.Right.Collection)
	}
	if len(focus) == 0 || len(focus) > ceiling {
		return known, false
	}
	return focus, true
}
