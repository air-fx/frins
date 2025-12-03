# Insurance Fraud Detection - Requirements Document

**Date:** December 2025
**Status:** Initial Discussion - Draft Requirements

---

## Project Purpose

We need a system to automatically identify suspicious groups of insurance policies that might be part of organized fraud schemes. The challenge is that fraudsters are smart - they don't create obvious connections between their fake accounts. We need to find the hidden relationships.

## The Problem We're Solving

Right now, individual policies might look fine on their own, but when you see them together, patterns emerge. For example:
- Multiple "unrelated" accounts using the same credit card
- Different policyholders all living at the same address
- The same person listed as a driver across many different policies
- Vehicles being insured by multiple different account holders

These connections aren't always obvious because the accounts don't share the same account number or primary policyholder. We need to dig deeper to find the links.

## What We Want to Build

An automated system that:

1. **Looks for hidden connections** between accounts that appear unrelated on the surface
2. **Finds groups of policies** that share common elements (payment methods, people, addresses, vehicles)
3. **Scores how suspicious each group is** based on what they share and how they're connected
4. **Produces a report** for fraud investigators to review manually

## Types of Fraud We Want to Catch

1. **Organized fraud rings** - Groups of people working together to defraud the company with multiple fake policies
2. **Identity theft schemes** - Same person's information being used across many different accounts
3. **Ghost broker operations** - Fake insurance agents creating numerous policies through a central operation
4. **Address stacking** - Too many policies registered at a single residence
5. **Payment fraud** - Same payment method suspiciously used across many accounts
6. **Vehicle sharing schemes** - Same vehicles or drivers appearing on multiple unrelated policies

## What Data We Have

We have access to:
- Insurance account information (home and auto policies)
- Policy details and any changes made over time
- People involved (account holders, people insured, drivers)
- Property and vehicle information
- Payment methods used
- Historical records showing how things have changed over time

The data is updated every day and includes years of history.

## How It Should Work

### Daily Process
- Each day, the system looks at new or changed policies
- It finds connections between accounts through shared information
- It identifies groups of connected accounts (fraud rings)
- It calculates a suspicion score for each group
- High-scoring groups get exported for investigation

### What Investigators Get
- A list of suspicious account groups ranked by how likely they are to be fraud
- For each group: which accounts are involved, what they share, how they're connected
- Evidence showing the specific connections (shared payment card, same address, etc.)
- Export files they can open and review

## Success Criteria

The system is working well if:
- It finds fraud rings that investigators wouldn't spot manually
- It catches both obvious patterns and subtle, indirect connections
- Investigators can understand why a group was flagged (clear evidence)
- False alarms are manageable (not too many innocent groups flagged)
- It processes updates daily without manual intervention

## Technical Environment Constraints

We're working in a cloud analytics environment with some limitations:
- Cannot install custom software freely
- Must work within existing approved tools
- Need to work with large amounts of data (millions of records)
- Data is stored in a specific cloud storage system

## Implementation Approach

### Phase 1: Proof of Concept
Test that all required technical capabilities work in our environment using small sample data.

### Phase 2: Build with Real Data
Connect to actual insurance data and process larger volumes.

### Phase 3: Scoring and Tuning
Refine how we calculate suspicion scores based on what investigators find useful.

### Phase 4: Automation
Set up daily automated processing and reporting.

### Phase 5: Production
Deploy for ongoing fraud detection with monitoring and feedback from investigators.

## Key Decisions Made

1. **Focus on account-level fraud rings** - Not individual policy-level issues (at least initially)
2. **Automated detection, human review** - System finds suspects, people make final decisions
3. **Use existing data only** - Work with what we already have, no new data collection needed
4. **Daily batch processing** - Not real-time, runs once per day
5. **Start simple, iterate** - Basic detection first, improve based on feedback

## What's Out of Scope (For Now)

- Claims fraud detection (focusing on application/policy fraud first)
- Real-time fraud prevention at point of sale
- Predictive models using machine learning
- Integration with other systems (initially just exports for review)
- Automated policy cancellation or blocking

## Open Questions to Resolve

1. What suspicion score threshold should trigger investigation? (Will tune based on feedback)
2. How far back in history should we look? (Likely 2 years, but flexible)
3. How do we handle legitimate scenarios that look suspicious? (Examples: large families, property management companies)
4. What's an acceptable false positive rate for investigators?

## Success Metrics

We'll measure success by:
- Number of actual fraud rings discovered
- Time saved for investigators vs. manual review
- Percentage of flagged cases that turn out to be real fraud
- Investigator satisfaction with the quality of leads

## Timeline Expectations

- Proof of concept: 2 weeks
- Initial working system: 8-10 weeks
- Production deployment: 10-12 weeks
- Ongoing tuning: Continuous based on results

---

**Next Steps:**
1. Validate technical approach with proof of concept
2. Get sample output in front of investigators for feedback
3. Refine scoring based on what investigators find most useful
4. Build out full automation for daily processing

**Stakeholders:**
- Fraud Investigation Team (primary users)
- Data Team (technical implementation)
- IT (infrastructure support)
- Business Leadership (oversight)
