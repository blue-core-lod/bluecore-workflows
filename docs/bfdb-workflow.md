# How Blue Core imports new Library of Congress records

The BFDB workflow brings newly published BIBFRAME records from the Library of Congress into Blue Core. Airflow runs the workflow, which it calls a *DAG*. The workflow imports additions only; it does not copy edits or deletions from the Library of Congress.

## What it imports

| Record type | Imported by default? |
| --- | --- |
| Work | Yes |
| Instance | Yes |
| Hub | No |

## What happens during a run

1. **Check for new Works and Instances.** Each list of announcements has a saved bookmark: the publication date through which the workflow has recorded progress. The workflow looks for additions published after that date, through the date of the run.
2. **Download and load the records.** The workflow checks that each download contains the expected record and record type, then loads the records into Blue Core in groups.
3. **Check for new Hubs, if enabled.** This step waits until the Works and Instances finish without errors. It can still run if there were no new Works or Instances.
4. **Save progress and tidy up.** The workflow saves the bookmarks together only after all enabled record types finish without load errors. It then removes the temporary downloads. A record type with no additions keeps its previous bookmark.

## When it runs and what happens if something goes wrong

The intended schedule is daily at midnight Eastern time. Automatic runs require a configured schedule and an unpaused workflow in Airflow. Only one run can be active at a time. Before running this DAG for the first time, the team must set its starting bookmark so the workflow knows where to begin.

If a load fails, the bookmarks do not move, and the workflow keeps any downloads from that run for troubleshooting. Some records may already have loaded before the failure; keeping the bookmarks unchanged means the next run checks the same period again rather than skipping additions. At the start of each run, the workflow clears downloads from earlier runs that have been untouched for more than seven days.
