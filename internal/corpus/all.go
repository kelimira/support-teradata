package corpus

// All is the behavioural corpus.
//
// The two halves are returned together and are never separable: a benign corpus
// producing no findings proves nothing unless the malicious corpus produces
// findings beside it, and Validate refuses a corpus missing either.
func All() []Scenario {
	return append(maliciousScenarios(), benignScenarios()...)
}
