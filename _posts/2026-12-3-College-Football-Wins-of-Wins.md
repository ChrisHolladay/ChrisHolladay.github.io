---
layout: post
title: "How Many Conference Wins Do Your Conference Wins Have?"
description: "How Many Conference Wins Do Your Conference Wins Have?"
tags:
  - Blogging
  - Statistics
  - Analysis
---

## How Many Conference Wins Do Your Conference Wins Have?

### Background

If you've ever spoken to me in the fall, you know that I'm a pretty big college football fan. I didn't grow up any kind of football fan, and despite going to Baylor during some of Baylor's best football-playing years in the team's 120+ years, it didn't catch then. Kind of just a postgrad acquisition as interests go, with the help of a family member who was a passionate University of Texas Longhorns fan.
Anyway, that's a meandering lead-in to a subreddit that I lurk on in the fall: r/CFB, the largest dedicated college football forum on the internet. Every week during the season, each major conference gets a discussion post, and there's one user who's been running a series for a few years, about "Wins of Wins". The gist of the measure is that you simply take all of the conference opponents that your preferred team has beaten to date, and sum up all of those teams' conference wins. It's something of an natural and semi-indirect weighting scheme that I've long thought is fairly brilliant, because it accounts for massive upsets by rewarding the winner substantially, while early-season wins over good teams will naturally appreciate in value as the season progresses and those teams pick up more wins of their own. Case in point, UCF beat BYU a few months ago; UCF finished the season ranked ninth in the conference while BYU finished at third, but all of BYU's wins contributed so much to UCF's wins-of-wins count that the Knights (citronauts, for the old-timers!) finish sixth in the conference in that metric, with ~44% of their wins-of-wins coming from just that win over BYU.
So you see the fascinating aspects of this measure. I'm not really interested in running specific analyses here, but I think this is a fun time to build some good vizzes.

# Data Manipulation
On the [2026 Big XII season Wikipedia page](https://en.wikipedia.org/wiki/2026_Big_12_Conference_football_season), there's a table for each week of the season, and whoever maintains that page was kind enough to color-code the conference games versus the non-conference games, which makes it about a 5~10 minute project to copy all of those tables into one long sheet in Excel, then to remove all of the non-conference games.
After you do that, you can pull it into R, and you pivot that out into a table of each team's wins count by week. Something like this:

<img width="408" height="178" alt="image" src="https://github.com/user-attachments/assets/be4958c1-c280-40fe-a8aa-ada79638f868" />

And then you can flatten that table out into a long-formatted table with code like this:

``` r
 WinsLong = pivot_longer(data = WinsByWeek,
               cols = -Week, #this is the column not being pivoted, so it'll be included in all of the rows.
               names_to = "Team",
               values_to = "Wins")
```

With that in hand, and with the original long-form list of wins named `WinsCalendarLong` here, you can use code like this to build a big dataframe for each week/team combo, with a sub-row for each win that team has before/on that week:

``` r
games_wins_long <- 
        sqldf("SELECT DISTINCT
                    wk.week AS long_wk
                    , tm.Team
                    , wcl.week AS game_week
                    , wcl.Opp
                    , wl.Wins
               FROM (SELECT DISTINCT Week, Team, Opp
                      FROM WinsCalendarLong 
                     --WHERE Week <= 10
                     ) AS wk
               CROSS JOIN (SELECT DISTINCT Team 
                            FROM WinsCalendarLong) AS tm
               LEFT JOIN WinsCalendarLong wcl 
                      ON wcl.Team = tm.Team
                      AND wcl.Week <= wk.Week
               LEFT JOIN WinsLong wl
                      ON wl.Team = wcl.Opp
                      AND wl.Week = wk.Week
               --ORDER BY tm.Team, wk.Week, wcl.Week --> This makes the formatting prettier if you just want to look at this table
              ")
```

With that in hand, all that's left is to sum up the wins by team/week, and pivot it out like so:

``` r
  sqldf("SELECT Long_Wk, Team, SUM(CASE WHEN Wins = 0 THEN 0.5 ELSE Wins END) AS WinsOfWins
         FROM games_wins_long gwl
         GROUP BY Long_Wk, Team ") |>  
    pivot_wider(names_from = Team,
                values_from = WinsOfWins )
```

Which leaves you with a nice table like this!

<img width="652" height="168" alt="image" src="https://github.com/user-attachments/assets/e9dd0104-0e96-48a5-bc05-f90213df6d72" />

Unfortunately, it naturally orders the columns by alphabetizing the column names. I'll have to find a way to reorder those, I'm sure there's a relatively easy way to do that, but it's getting late for the night. C'est la vie.

I think it'll have to wait until tomorrow, but I'd really like to do two vizzes with this: a line plot showing how the teams moved up relative to each other as the season progressed, and then a stacked bar chart that shows how much of each team's wins-of-wins total they owe to each of their wins.
I like to let Spotify wander to find me new music while I work on these posts, so I though it'd be nice to recommend the best songs I've been jamming to when I do each post! Tonight's songs are *Temporary Towns* by Charles Wesley Godwin and *The Man From Waco* by Charley Crockett.
