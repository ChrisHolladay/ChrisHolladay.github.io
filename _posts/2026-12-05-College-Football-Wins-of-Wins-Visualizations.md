---
layout: post
title: "Big XII Football: 2026 Wins-of-wins Visualizations"
description: "Visualizing Wins-of-wins Over Time and Contributions By Team"
tags:
  - Blogging
  - Visualization
  - Analysis
  - College Football
---

## A Couple Thoughts on Visualizing Wins-of-wins Measures for College Football

### Background

In my last post, I expounded on a measure I've been interested in: comparing college football teams within a conference based on how many conference wins the teams being compared have. I don't know if there's a more apt descriptor than "Wins of wins", although I've thought that "indirect wintotals" or "second-order win totals" both could have merit.

To that end, it's time to apply the "A picture tells a thousand words" logic to this pursuit. Code is included below.


## 1. Line Plot: Changes Over the Course of the Season

Right off the bat, I'm interested in how each team's wins-of-wins total progressed over the course of the season, from week to week.

<img width="1560" height="1011" alt="image" src="https://github.com/user-attachments/assets/ce3eddfa-016b-407b-9282-633f45bcde29" />

This is a bit of a convoluted build, on the code side. TO start, I pulled down a list of all of the teams' wins by week from Wikipedia and reformatted it in Excel to get this pair of dataframes:

## 2. Stacked Bar Chart: How Much of Each Team's Final Wins-of-wins Total Do They Owe to Each Opponent?

This is simpler: it's a breakdown of the share of each team's final wins-of-wins total that each beaten opponent is responsible for. While R's default colors are great, I preferred to use the teams' actual colors.

<img width="744" height="394" alt="image" src="https://github.com/user-attachments/assets/24ea4fb1-f594-4440-b421-3560885ce6de" />


## 3. Code

Right off the bat, this is the data setup to get started: **Winslong** has a row for each team, for each week of the season, which has the team's number of conference wins at the end of that weekend.

<img width="134" height="167" alt="image" src="https://github.com/user-attachments/assets/435edd63-8797-43b5-a9bf-0da226ba151a" />

**WinsCalendarLong** has a row for each conference game played in the season, listing the winner and the loser.

<img width="131" height="168" alt="image" src="https://github.com/user-attachments/assets/e7ca4bac-b7e5-4b94-8bf0-bec50cf54848" />

From there, this code constructs the data frames necessary for the visualizations:
``` r
# Build a big dataframe for each week/team combo, with a sub-row for each win that team has before/on that week.
# After that, sum up the wins by team/week and pivot it.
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
               --ORDER BY tm.Team, wk.Week, wcl.Week 
              ")

# Create the table of wins-of-wins by week
  Weekly_wow <- sqldf("SELECT Long_Wk, Team, SUM(CASE WHEN Wins = 0 THEN 0.5 ELSE Wins END) AS WinsOfWins
         FROM games_wins_long gwl
         GROUP BY Long_Wk, Team ") |>  
    pivot_wider(names_from = Team,
                values_from = WinsOfWins )
  Weekly_wow[is.na(Weekly_wow)] <- 0    

# Pivot the weekly table out to long-form for visualization purposes
  Weekly_wow
  Weekly_wow_long <- 
    pivot_longer( data = Weekly_wow,
                  cols = -long_wk,
                  names_to = 'Team',
                  values_to = 'Wins.of.wins')
  end_labels <- Weekly_wow_long %>%
    group_by(Team) %>%
    filter(long_wk == max(long_wk))

```

With these in place, this is the code to generate the line plot:

``` r
  ggplot(Weekly_wow_long, 
         aes(x = long_wk, y = Wins.of.wins, color = Team)) +
    geom_line(linewidth = 1) + 
    geom_label_repel(data = end_labels,
                     aes(label = Team),
                      nudge_x = 0.3,
                     direction = 'y',
                     hjust = 0,
                     # segment.color = 'grey50',
                     show.legend = FALSE,
                     size = 3,
                     label.padding = 0.15
                      ,box.padding = 0.05
                     ) + 
    scale_x_continuous(expand = expansion(mult = c(0.05, 0.25))) + 
    theme_minimal() + 
    theme(legend.position = 'none')
```

Next, this is the code to generate the stacked bar charts (with colors picked to match each team's colors): 

``` r
  # Probably want to use games_wins_long, but just the last week of it.
  barchart_df_long <- games_wins_long[games_wins_long$long_wk == 13,]
  
  # create a dataset
  specie <- c(rep("sorgho" , 3) , rep("poacee" , 3) , rep("banana" , 3) , rep("triticum" , 3) )
  condition <- rep(c("normal" , "stress" , "Nitrogen") , 4)
  value <- abs(rnorm(12 , 0 , 15))
  data <- data.frame(specie,condition,value)
  
  # Stacked
  ggplot(barchart_df_long, aes(fill=Opp, y=Wins, x=Team)) + 
    geom_bar(position="stack", stat="identity") + 
    scale_fill_manual(values = 
                        c("#8C1D40", #ASU
                          "#154734", #Baylor
                          "#0047BA", #BYU
                          "#CFB87C", #Colorado
                          "#C8102E", #Iowa State
                          "#512888", #Kansas State
                          "#0051BA", #Kansas
                          "#FF7300", #OK State
                          "#A3A9AC", #TCU
                          "#E90802", #Texas Tech
                          "#0C234B", #Arizona
                          "#B8011C", #Cincinnati
                          "#EDB80D", #UCF
                          "#418FDE", #Houston
                          "#EAAA00", #WVU
                          "#FFFFFF" #placeholder for Utah, but nobody beat Utah, so they're not in anyone's bar.
                          ))
```

I'm sure there was a more graceful way to do the, but I enjoyed the exercise. The song of tonight was Zach Bryan's *El Dorado*.

