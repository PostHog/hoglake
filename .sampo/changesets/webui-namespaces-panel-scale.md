---
hoglake: patch (webui)
---

The console's catalog page lists namespaces in natural order (`team_2` before `team_18219` before `team_150522`), with remote schemas still grouped last, and shows their count in the panel heading ("Namespaces (2,140)"). A filter box matches any part of a name, ignoring case, and lists a namespace named exactly as the filter first; while a filter is set the heading reads "12 of 2,140", and the filter is kept in the URL as `?ns=`, so a link carries it and Back from a namespace returns to the filtered list. The panel shows 50 namespaces at a time, with "Show more (50 of 2,140 shown)" for the next 50, so a catalog with thousands of namespaces no longer pushes the page far below the snapshot timeline. Creating a namespace sets the filter to its name, so the new row is on screen (#807).
