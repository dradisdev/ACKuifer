# ACKuifer — Session Log

Two dated lines per completed or paused item, appended by `/next` or `/pause` (newest at the bottom).
This file is public: no hosts, IPs, credentials, or house numbers.

- 2026-11-10 — D-1: paused — crawler listing fix committed and tested; live census blocked by the portal's bot check
  Resume: see "Resume here" under D-1 in FINISH_PLAN.md
- 2026-11-11 — D-1: crawler now lists every Laserfiche folder in full (scroll fix, redraw wait, bot-check handling, empty folders read as 0); full portal census matched on every folder
  Verified on staging; awaiting promotion to main (staging crawl still running)
- 2026-11-11 — D-2: paused — coverage guard committed and tested; merge to staging waits for the running staging crawl
  Resume: see "Resume here" under D-2 in FINISH_PLAN.md
- 2026-11-11 — D-2: paused — coverage guard merged to staging; D-1 staging crawl checked clean; capped-run fire drill not yet run
  Resume: see "Resume here" under D-2 in FINISH_PLAN.md
- 2026-11-12 — D-2: coverage guard flags short folder listings as degraded and the dead man's switch alerts on them; capped-run fire drill produced a degraded run and an alert email
  Verified on staging; awaiting promotion to main (with D-7 and D-3b)
- 2026-11-13 — D-9: a failed digest no longer marks its results as notified (retried next run, failure noted on the run); a failed dead man's alert no longer starts its cooldown (N-12)
  Verified on staging; awaiting promotion to main (with D-1, D-2, D-7 and D-3b)
- 2026-11-14 — D-7: new subscribers only get results discovered after they subscribed (per neighborhood; email and SMS), so a first digest no longer floods them with old records
  Verified on staging; awaiting promotion to main (with D-1, D-2, D-9 and D-3b)
- 2026-11-15 — N-11: a deploy no longer starts a full Laserfiche crawl; the crawler runs only at its scheduled time or when a catch-up or forced run is asked for
  Verified on staging; awaiting promotion to main (with D-1, D-2, D-7, D-9 and D-3b)
- 2026-11-15 — D-3b: paused — label code and migration on staging; labelled-result check waits on the D-3 rehearsal and the production fingerprint check
  Resume: see "Resume here" under D-3b in FINISH_PLAN.md
- 2026-11-15 — D-3b: paused — staging catch-up rehearsal running (two docs reset to re-find); label check waits for the crawl to finish
  Resume: see "Resume here" under D-3b in FINISH_PLAN.md
- 2026-11-16 — D-3b: digest emails and SMS label a report as "older report, newly added" when it was sampled more than 90 days before ACKuifer found it; the map shows no label, and the catch-up switch only starts a crawl
  Verified on staging; awaiting promotion to main (with D-1, D-2, D-7, D-9 and N-11)
- 2026-11-16 — D-3 (street names): each street shows one standard spelling on the map, in the results list, digests and SMS (abbreviations spelled out, known corrections such as Fifth Way and Millbrook Road), and stray house-number fractions or extra address text are never shown
  Verified on staging; D-3 itself waits for the Dec 2 promotion and catch-up
- 2026-11-17 — D-8 (street names): the operator's decisions on the remaining street spellings are applied on the map, in the results list, digests and SMS (missing suffixes added, apostrophes dropped, Long Pond Drive, Shawkemo Hills Lane, Brier Patch Road, free text trimmed); Miacomet, West Miacomet and Somerset pairs stay separate, and place-name searches are unchanged
  Verified on staging; goes out with the Dec 2 promotion; D-8 seeded-row check still open
- 2026-11-18 — D-5: paused — MassDEP checked against the portal (all documents ingested, no parse errors, daily schedule kept on purpose); the scraper now reads every page of the list, waiting for the first scheduled staging run
  Resume: see "Resume here" under D-5 in FINISH_PLAN.md
- 2026-11-18 — D-6: production has no parser-garbled PFAS6 totals left (no backfill needed); the three discrepancies found since June match their lab reports; the Partition A scripts check the current database identity and run dry in a read-only session
  Verified on production (read-only) after a staging rehearsal; script changes go to staging with this merge
- 2026-11-19 — D-5: MassDEP runs once a day on schedule (not on every deploy) and reads every page of the portal list; its first scheduled staging run found all 51 documents with no errors
  Verified on staging; goes out with the Dec 2 promotion
- 2026-11-19 — D-8: the 16 prototype-seeded results match a fresh parse of their reports on staging and production (PFAS6, compounds, status, street, sample date), so no backfill is needed; the check reads the portal once and the database read-only
  Verified on staging and production (read-only); street-name display fixes go out with the Dec 2 promotion
- 2026-11-19 — S-5: Railway variables inventoried for every service in both environments; links in digest emails now verify on the site, staging links point at staging, staging services follow database password changes, and unused variables (including SMS) are removed
  Verified on production and staging; production laserfiche-cron cleanup waits for the Dec 4 promotion step
- 2026-11-22 — S-1: on Railway, the site refuses to start without a real admin password and signing key, and the scraper crons without a real signing key (no more "changeme" default); every service logs one line saying whether the check is enforcing
  Verified on staging (including a deliberate placeholder deploy that was refused); goes out with the Dec 4 promotion
- 2026-11-23 — S-3: database scripts and migrations now share one identity check (server and database name, with a wide row-count sanity range), each passes on its own environment and refuses the other, and finished one-off scripts are retired so they can't run by accident
  Verified on staging and production (read-only and dry runs); goes out with the Dec 4 promotion
- 2026-11-24 — S-4: staging database password rotated after earlier exposure; the old password is refused and every staging service runs on the new one
  Verified on staging (site, both scraper crons, and a scheduled MassDEP run); no production change
- 2026-11-24 — S-3b: database scripts now recognise each environment by its public connection host instead of a server address that changes on every database restart; the address is still shown for the record
  Verified on staging and production (read-only and dry runs); goes out with the Dec 4 promotion
- 2026-11-24 — S-6: email sending keys are now send-only, limited to the site's domain and separate for staging and production; map tokens only work from their own sites; production email links now use the address that serves the site (they had been landing on the homepage)
  Verified on staging and production; production laserfiche-cron switches keys at the Dec 4 promotion, then the old email key is deleted
- 2026-11-24 — F-3: paused — privacy page plan and draft text proposed; waiting on text approval and three decisions (retention wording, contact address, feedback/analytics lines)
  Resume: see "Resume here" under F-3 in FINISH_PLAN.md
- 2026-11-28 — F-3: privacy page with the approved text, linked from every public page and every email footer; map search now keeps typed addresses out of URLs and logs (links carry only the neighborhood), and reload/Back work in Safari
  Verified on staging; awaiting promotion to main (operator holding)
- 2026-11-29 — A-1: Plausible analytics on public pages (production only), with events for sign-up steps, unsubscribes, 404s and report clicks, neighborhood-level page views, UTM tags on digest links and a real 404 page; subscriber tokens and searched addresses are never sent
  Verified on staging; awaiting the second promotion, then the production check
- 2026-11-29 — F-5: a click on a results-table row now moves the map once, however many times filters were changed
  Verified on staging; goes out with the second promotion
- 2026-11-29 — D-11: paused — not started on a branch; MassDEP geocode backlog analysed read-only (flagged rows are unplaced and not public), and the /admin Keep button that would have published them at a stand-in point was removed
  Resume: see "Resume here" under D-11 in FINISH_PLAN.md
- 2026-11-30 — D-11: MassDEP results re-checked against the lab's own reports: totals now follow the lab (trace-only results show as Non-detect with a note, lab estimates are marked), duplicate and field-blank entries are hidden, missed addresses are placed by neighborhood-safe rules, and the scraper reads the lab pages directly
  Verified on staging (restore rehearsed); production needs migration 006 and the correction at the second promotion
- 2026-11-30 — D-12: MassDEP lab samples missing from the database are added by the D-11 rules (placed only when the neighborhood is certain, otherwise queued for review), the 2023 hidden results are corrected to the lab's values and shown, and Board of Health reports were checked for lab-estimate flags (none found)
  Verified on staging (restore rehearsed); production run follows D-11's correction at the second promotion
- 2026-11-30 — D-10: paused — production runbooks for Dec 7, the second promotion and launch written and reviewed; guard pre-flight updated for the new scripts; waiting on the Dec 1 crawl to re-check what it adds
  Resume: see "Resume here" under D-10 in FINISH_PLAN.md
- 2026-12-02 — D-13: paused — search discovery, per-report time limit and held-alert log lines on staging; staging backlog run and reconciliation passed, close-out and PRD update next
  Resume: see "Resume here" under D-13 in FINISH_PLAN.md
- 2026-12-07 — D-3: paused — first promotion done (D-10 corrections applied and checked on production); production catch-up run started from a one-time cron schedule and is running
  Resume: see "Resume here" under D-3 in FINISH_PLAN.md
- 2026-12-08 — D-3: the production catch-up finished cleanly and every report in the folders the crawler walks is now in the database; the crawler is back on its normal schedule and the three reports it couldn't read were entered by hand
  Verified on production (read-only checks of the run, held-report alert, reconciliation, street names and dates); two older stuck reports join the hand-entry queue
- 2026-12-08 — D-10: lab-certified totals confirmed on production for every report the catch-up added, and the held-report alert worked end to end
  Verified on production; runbooks for the second promotion and launch updated for how the crawler's cron service starts runs
- 2026-12-08: D-3. Published an older hand-entered well report as the lab reported it: PFAS6 1.9 ng/L, Detect, below the state limit. The field blank read nearly the same (PFOS 1.8, PFOA 0.78 J, PFHxS 1.4 J), and the lab noted "Sample ID's on Eurofins labels are smudged and unreadable."
  Decision: publish the lab's certified data as reported, without adjusting or withholding it. No trace note, since that note applies only to Non-detect totals.
- 2026-12-09 — D-16: a confirmed subscriber who asks for a new neighborhood gets an "Add" email whose link pre-checks it, and saving keeps the start dates of the neighborhoods they already had
  Verified on staging (sign-up again, email, manage page, read-only database check); production's MassDEP correction numbers re-checked read-only, unchanged since Dec 3, ready for the second promotion
- 2026-12-09 — D-13: paused — second promotion live with the MassDEP corrections applied; the report backlog run and an address-search fix are still to do
  Resume: see "Resume here" under D-13 in FINISH_PLAN.md
- 2026-12-10 — D-13: production's backlog run found every PFAS report on the portal: 185 new reports, 123 published, 62 held for hand entry
  Verified read-only: reconciliation shows none missing, every held report announced, and no impossible dates or house numbers on the public map
- 2026-12-11 — Search fix and copy: on production, address search finds a street typed with or without an apostrophe, sign-up and feedback accept email addresses with an apostrophe, the search box has a clear button, and the homepage and sign-up page note that homes on Town water aren't shown
  Verified on staging and production (live searches, the feedback form, the clear button on a phone); alerts are now called "ACKuifer Alerts" on the site and in its emails
