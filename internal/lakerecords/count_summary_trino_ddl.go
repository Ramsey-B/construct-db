package lakerecords

import "jsonstorage/internal/execution/trino"

// Only the paged Trino lifecycle is enrolled by current code. Retired inline
// job rows/holds already in a control database remain untouched as evidence;
// this schema neither creates those tables nor replays their jobs.
const countSummaryTrinoDDL = trino.SummaryJournalDDL + trinoSummaryAdmissionDDL + trinoSummaryScopeDDL + trinoSummaryPlanDDL + trinoSummaryAssemblyDDL + trinoSummaryPublicationDDL + trinoSummaryRetirementDDL + trinoSummaryCleanupDDL + trinoSummaryHostDDL + trinoSummaryQueueDDL
