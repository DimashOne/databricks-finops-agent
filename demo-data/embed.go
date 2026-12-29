// Package demodata holds synthetic billing data. No row describes a real account.
package demodata

import _ "embed"

const DailySampleName = "databricks-daily-sample.csv"

// DailySampleCSV is a 42-day series in the shape of the billing system tables, with one spike on the last
// day but one, one untagged SQL warehouse and one tag value with two spellings.
//
//go:embed databricks-daily-sample.csv
var DailySampleCSV []byte
