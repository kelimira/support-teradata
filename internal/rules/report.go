package rules

import (
	"fmt"
	"strings"
)

// Report renders a finding for a human.
//
// It is written for the person who has to decide whether to act at 3am, so it
// leads with what happened and to what, and it always shows what was considered
// and ruled out. The design calls `benign_patterns_checked` "what earns trust
// after the first false positive" — a report that shows only its conclusion asks
// to be trusted, and one that shows its reasoning can be argued with, which is
// the more useful property.
func Report(f Finding) string {
	var b strings.Builder

	head := map[Verdict]string{
		VerdictFinding:            "FINDING",
		VerdictSuppressed:         "no finding — explained",
		VerdictBelowThreshold:     "no finding — below threshold",
		VerdictNoDestruction:      "no finding — nothing destroyed",
		VerdictUndecidable:        "UNDECIDABLE — evidence incomplete",
		VerdictObservationWithGap: "OBSERVATION — with a gap in what could be seen",
	}[f.Verdict]
	if head == "" {
		head = string(f.Verdict)
	}

	fmt.Fprintf(&b, "%s", head)
	if f.Verdict == VerdictFinding {
		fmt.Fprintf(&b, "  [severity %s]", f.Severity)
	}
	fmt.Fprintf(&b, "\n%s\n\n", f.Explanation)

	if len(f.Tables) > 0 {
		fmt.Fprintf(&b, "  %-34s %10s %10s %8s  %s\n", "relation", "removed", "table size", "share", "refilled")
		for _, t := range f.Tables {
			removed := fmt.Sprintf("%d", t.RowsDeleted)
			if t.Truncated {
				removed = "all"
			}
			size, share := "unknown", "—"
			if t.SizeKnown {
				size = fmt.Sprintf("%d", t.TableSize)
				share = fmt.Sprintf("%.1f%%", t.Proportion*100)
			}
			refilled := "no"
			if t.Refilled {
				refilled = "yes"
			}
			fmt.Fprintf(&b, "  %-34s %10s %10s %8s  %s\n", t.Relation, removed, size, share, refilled)
		}
		fmt.Fprintln(&b)
	}

	if len(f.Gaps) > 0 {
		fmt.Fprintf(&b, "  GAPS — rows that left with no event to explain them:\n")
		for _, g := range f.Gaps {
			fmt.Fprintf(&b, "    %-32s %d row(s)\n", g.Relation, g.Unexplained)
			fmt.Fprintf(&b, "      %s\n", g.Reason)
		}
		fmt.Fprintf(&b, "    the stream saw none of this; PostgreSQL does not replicate DDL\n\n")
	}

	if o := f.Observed; o != nil {
		fmt.Fprintf(&b, "  destruction observed in %d transaction(s)\n", o.Transactions)
		if o.FirstDestructive != nil {
			fmt.Fprintf(&b, "    first  %s\n", describe(*o.FirstDestructive))
			fmt.Fprintf(&b, "    last   %s\n", describe(*o.LastDestructive))
		}
		// Said plainly, because "the attack started here" is the natural
		// misreading and it is a claim this cannot support.
		fmt.Fprintf(&b, "    this is where destruction was SEEN, not where it began — no onset estimate is made\n\n")
	}

	// Always printed, including when nothing suppressed and including when a
	// check could not run. A discriminator that appears only when it fires makes
	// a missing finding indistinguishable from one never generated.
	fmt.Fprintf(&b, "  benign patterns checked:\n")
	for _, c := range f.Checks {
		mark := "not matched"
		switch {
		case c.Suppresses:
			mark = "MATCHED"
		case c.Raises:
			mark = "EXCEEDED"
		case !c.Applied:
			mark = "not applicable"
		}
		fmt.Fprintf(&b, "    %-22s %-15s %s\n", c.Name, mark, firstNonEmpty(c.Detail, c.Reason))
	}

	if f.FindingID != "" {
		fmt.Fprintf(&b, "\n  finding %s   ruleset %s   features %s", f.FindingID, f.RulesetVersion, f.FeatureVersion)
		if f.SourceID != "" {
			fmt.Fprintf(&b, "   source %s", f.SourceID)
		}
		fmt.Fprintln(&b)
	}
	return b.String()
}

func describe(p Point) string {
	parts := []string{}
	if p.CommitTime != "" {
		parts = append(parts, p.CommitTime)
	}
	if p.TransactionRef != "" {
		parts = append(parts, "xid "+p.TransactionRef)
	}
	if p.CommitPosition != "" {
		parts = append(parts, "at "+p.CommitPosition)
	}
	if len(parts) == 0 {
		return "(no position recorded)"
	}
	return strings.Join(parts, "  ")
}

func firstNonEmpty(a, b string) string {
	if a != "" {
		return a
	}
	return b
}
