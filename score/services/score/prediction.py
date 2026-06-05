# -*- coding: utf-8 -*-
"""
Created on Mon May 11 13:28:29 2026

@author: hurai
"""

import threading
import collections
from collections import defaultdict
import random
from score.services.score.config import LD_DECK, OUTCOMESCORE, NUMSIMULATIONS1, NUMSIMULATIONS2, LD_FULLDECK
from score.services.score import common
import hashlib, random
from statistics import mean, stdev

class LRUSimulationCache:
    def __init__(self, maxsize=NUMSIMULATIONS1):
        self.maxsize = maxsize
        self.cache = collections.OrderedDict()
        self.locks = {}
        self.global_lock = threading.Lock()

    def get_or_run(self, key, func, *args, **kwargs):
        with self.global_lock:
            if key in self.cache:
                # Move key to end to mark as recently used
                self.cache.move_to_end(key)
                return self.cache[key]
            if key not in self.locks:
                self.locks[key] = threading.Lock()

        # Lock per key ensures single run per unique simulation key
        with self.locks[key]:
            with self.global_lock:
                # Double check after acquiring lock
                if key in self.cache:
                    self.cache.move_to_end(key)
                    return self.cache[key]

                # Run the function outside the global lock to avoid blocking other threads
            result = func(*args, **kwargs)

            with self.global_lock:
                self.cache[key] = result
                # Cleanup lock after use
                del self.locks[key]

                # Evict oldest if we're over max size
                if len(self.cache) > self.maxsize:
                    oldest_key, _ = self.cache.popitem(last=False)
                    # print(f"Evicted cache key: {oldest_key}")

            return result

    def invalidate_key(self, key):
        with self.global_lock:
            if key in self.cache:
                del self.cache[key]
            if key in self.locks:
                del self.locks[key]

    def clear_all_cache(self):
        with self.global_lock:
            self.cache.clear()
            self.locks.clear()

# Instantiate the cache globally with a reasonable max size
simulation_cache = LRUSimulationCache(maxsize=NUMSIMULATIONS1)
#bookmaker_simulation_cache = LRUSimulationCache(maxsize=NUMSIMULATIONS1)



def _make_seed(*args):

    h = hashlib.sha256(repr(tuple(args)).encode()).hexdigest()
    return int(h, 16) % (2**32)

def _median_from_freq(freq_dict, total_count):

    if total_count == 0:
        return 0
    keys = sorted(freq_dict.keys())
    cum = 0
    half = total_count / 2.0
    for k in keys:
        cum += freq_dict[k]
        if cum >= half:
            return k
    return keys[-1]

def predictions(commentary_id, commentary_team, match_type_id, current_ball,
                current_score, remaining_wickets, card, current_innings,
                target_score, over_1, over_2, remainings_balls, total_overs):
    global LD_DECK
    key = f"{commentary_id}_{commentary_team}"
    if key not in LD_DECK:
        # Handle missing deck case gracefully
        raise ValueError(f"Deck not found for key: {key}")


    deck = LD_DECK[key]

    seed = _make_seed(current_ball, current_score, remaining_wickets, card,
                      current_innings, target_score, remainings_balls, total_overs)
    rng = random.Random(seed)
    
    score_frequencies = defaultdict(int)
    innings_score_frequencies = defaultdict(int)
    market_score_freq_1 = defaultdict(int)
    market_score_freq_2 = defaultdict(int)
    market_wicket_freq = defaultdict(int)
    wght_win_prob = []
    wght_lose_prob = []

    if current_innings == 1:
        simulations = NUMSIMULATIONS1
    else:
        simulations = NUMSIMULATIONS2

    for _ in range(simulations):
        wickets_left = remaining_wickets
        balls_left = remainings_balls
        current_total_score = current_score

        while balls_left > 0 and wickets_left > 0:
            outcome = rng.choice(deck)

            current_total_score += OUTCOMESCORE[outcome][0]
            wickets_left -= OUTCOMESCORE[outcome][1]
            balls_left -= OUTCOMESCORE[outcome][2]

        if balls_left == 6 * (total_overs - over_1) and OUTCOMESCORE[outcome][2] == 1:
            market_score_freq_1[current_total_score] += 1
        if balls_left == 6 * (total_overs - over_2) and OUTCOMESCORE[outcome][2] == 1:
            market_score_freq_2[current_total_score] += 1

        score_frequencies[current_total_score] += 1
        innings_score_frequencies[current_total_score] += 1

    for _ in range(simulations):
        wickets_left = remaining_wickets
        score_at_wicket = current_score

        while wickets_left == remaining_wickets:
            outcome = rng.choice(deck)
            score_at_wicket += OUTCOMESCORE[outcome][0]
            wickets_left -= OUTCOMESCORE[outcome][1]
            if OUTCOMESCORE[outcome][1] == 1:
                market_wicket_freq[score_at_wicket] += 1
                break


    
    if len(market_wicket_freq)==0:
        market_wicket_freq[current_total_score] += 1
        
    predicted_value_over_session_1 = common.find_fifty_percent(market_score_freq_1, simulations)
    predicted_value_over_session_2 = common.find_fifty_percent(market_score_freq_2, simulations)
    
    
    total_innings = sum(innings_score_frequencies.values())
    total_wicket = sum(market_wicket_freq.values())
    predicted_value_innings_run = _median_from_freq(innings_score_frequencies, total_innings)
    predicted_value_fow = _median_from_freq(market_wicket_freq, total_wicket)

    if current_innings == 1:
        for i in list(score_frequencies.keys()):
            win_count = 0
            lose_count = 0

            for _ in range(simulations):
                score = current_score
                wickets = remaining_wickets
                balls = remainings_balls

                while balls > 0 and wickets > 0 and score <= i:
                    outcome = rng.choice(deck)
                    score += OUTCOMESCORE[outcome][0]
                    wickets -= OUTCOMESCORE[outcome][1]
                    balls -= OUTCOMESCORE[outcome][2]

                if score > i:
                    win_count += 1
                elif score < i:
                    lose_count += 1

            win_prob = win_count / simulations
            lose_prob = lose_count / simulations
            wght_win_prob.append(win_prob * score_frequencies[i])
            wght_lose_prob.append(lose_prob * score_frequencies[i])

        win_prob = round(sum(wght_win_prob) / simulations, 3)
        lose_prob = round(sum(wght_lose_prob) / simulations, 3)

    else:
        win_count = 0
        lose_count = 0
        tie_count = 0

        for _ in range(simulations):
            score = current_score
            wickets = remaining_wickets
            balls = remainings_balls

            while balls > 0 and wickets > 0 and current_score <= target_score:
                outcome = rng.choice(deck)
                score += OUTCOMESCORE[outcome][0]
                wickets -= OUTCOMESCORE[outcome][1]
                balls -= OUTCOMESCORE[outcome][2]

            if score > target_score:
                win_count += 1
            elif score < target_score:
                lose_count += 1
            else:
                tie_count += 1

        win_prob = round(win_count / NUMSIMULATIONS1, 3)
        lose_prob = round(lose_count / NUMSIMULATIONS1, 3)
        tie_prob = round(tie_count / NUMSIMULATIONS1, 3)

    return (
        predicted_value_over_session_1,
        predicted_value_over_session_2,
        predicted_value_innings_run,
        predicted_value_fow,
        win_prob,
        lose_prob,
    )


def cached_predictions(
    commentary_id,
    commentary_team,
    match_type_id,
    current_ball,
    current_score,
    remaining_wickets,
    card,
    current_innings,
    target_score,
    over_1,
    over_2,
    remainings_balls,
    total_overs,
):
    # Include all parameters relevant to simulation results in the key to avoid stale cache
    key = f"predictions_{commentary_id}_{commentary_team}_{match_type_id}_{current_ball}_{current_score}_{remaining_wickets}_{card}_{current_innings}_{target_score}_{over_1}_{over_2}_{remainings_balls}_{total_overs}"

    return simulation_cache.get_or_run(
        key,
        predictions,
        commentary_id,
        commentary_team,
        match_type_id,
        current_ball,
        current_score,
        remaining_wickets,
        card,
        current_innings,
        target_score,
        over_1,
        over_2,
        remainings_balls,
        total_overs,
    )









def simulate_one_innings_from_state(commentary_id,commentary_team,deck, current_score, remaining_wickets, remainings_balls, rng):
    
    
    score = current_score
    wickets = remaining_wickets
    balls_left = remainings_balls
    balls_used = 0
    while balls_left > 0 and wickets > 0:
        
        c = rng.choice(deck)
        runs, wk, consumes = OUTCOMESCORE[c]
        score += runs
        wickets -= wk
        if consumes == 1:
            balls_left -= 1
            balls_used += 1
        
    return score

# --- Simulate full opponent innings (used for 1st innings case)
def simulate_full_innings_from_fresh_deck(commentary_id,commentary_team, deck,rng, total_overs, starting_wickets=5):
    
    score = 0
    wickets = starting_wickets
    balls_left = total_overs * 6
    balls_used = 0
    while balls_left > 0 and wickets > 0:
       
        c = rng.choice(deck)
        runs, wk, consumes = OUTCOMESCORE[c]
        score += runs
        wickets -= wk
        if consumes == 1:
            balls_left -= 1
            balls_used += 1
        
    return score




# def bookmaker(commentary_id, commentary_team, match_type_id, current_ball,
#                 current_score, remaining_wickets, card, current_innings,
#                 target, over_1, over_2, remainings_balls, total_overs):
#     overs = int(current_ball)
#     balls_in_over = int(round((current_ball - overs) * 10))
#     balls_bowled = 6 * overs + balls_in_over
#     balls_left = 30 - balls_bowled
#     wickets_left = remaining_wickets
    
#     global LD_DECK
#     key = f"{commentary_id}_{commentary_team}"
#     if key not in LD_DECK:
#         # Handle missing deck case gracefully
#         raise ValueError(f"Deck not found for key: {key}")

#     deck = LD_DECK[key]
    
#     seed = _make_seed(current_ball, current_score, remaining_wickets,
#                       current_innings, target, len(deck))
#     rng = random.Random(seed)
#     total_runs = sum(OUTCOMESCORE[c][0] for c in deck)
#     ball_events = sum(1 for c in deck if OUTCOMESCORE[c][2] == 1)
#     avg_runs_per_ball = total_runs / ball_events if ball_events > 0 else 0.0
#     full_innings_par = avg_runs_per_ball * (total_overs * 6)
#     final_scores = []
#     # Sim zip

#     for _ in range(NUMSIMULATIONS1):
#         wickets_left = remaining_wickets
#         balls_left = remainings_balls
#         total_score = current_score

#         while balls_left > 0 and wickets_left > 0 and deck:
#             outcome = rng.choice(deck)
#             total_score += OUTCOMESCORE[outcome][0]
#             wickets_left -= OUTCOMESCORE[outcome][1]
#             balls_left -= OUTCOMESCORE[outcome][2]

#         final_scores.append(total_score)

    


#     if current_innings == 1:
#         # 1st innings → par-based probability
#         above_par = sum(1 for s in final_scores if s >= full_innings_par)
#         below_par = sum(1 for s in final_scores if s < full_innings_par)
#         total = above_par + below_par
#         win_prob = round(above_par / total, 3) if total > 0 else 0.5
#         lose_prob = round(below_par / total, 3) if total > 0 else 0.5
#     else:
#         # 2nd innings → target-based probability
#         win_prob = round(sum(1 for s in final_scores if s > target) / NUMSIMULATIONS1, 3)
#         lose_prob = round(sum(1 for s in final_scores if s < target) / NUMSIMULATIONS1, 3)

#     return  win_prob, lose_prob

    
def monte_carlo_simulation_bookmaker(commentary_id,commentary_team,match_type_id,current_ball,current_score,remaining_wickets,card,current_innings,target_score,over_1,over_2,remainings_balls,total_overs,deterministic_seed=False):
    wins = ties = losses = 0
    first_totals = []
    opponent_totals = []
    master_rng = random.Random(123456)
    global LD_DECK, LD_FULLDECK
    key = f"{commentary_id}_{commentary_team}"
    if key not in LD_DECK:
        # Handle missing deck case gracefully
        raise ValueError(f"Deck not found for key: {key}")

    deck = LD_DECK[key]
    full_deck=LD_FULLDECK[key]
    
    for t in range(NUMSIMULATIONS1):
        rng = random.Random(_make_seed(t)) if deterministic_seed else random.Random(master_rng.randint(0,2**31-1))
        # Simulate batting innings
        your_final = simulate_one_innings_from_state(
            commentary_id,commentary_team,deck, current_score, remaining_wickets, remainings_balls, rng
        )
        first_totals.append(your_final)

        # --- 1st innings: simulate opponent
        if current_innings == 1:
            opp_final = simulate_full_innings_from_fresh_deck(
                commentary_id,commentary_team, full_deck,rng, total_overs
            )
            opponent_totals.append(opp_final)
            if your_final > opp_final:
                wins += 1
            elif your_final < opp_final:
                losses += 1
            else:
                ties += 1

        # --- 2nd innings: compare to known target
        elif current_innings == 2:
            
            if your_final > target_score:
                wins += 1
            elif your_final == target_score:
                ties += 1
            else:
                losses += 1

        else:
            raise ValueError("innings must be 1 or 2.")

    win_prob = wins / NUMSIMULATIONS1
    lose_prob=losses/NUMSIMULATIONS1

    exp_innings_runs = mean(first_totals)
    
    return win_prob,lose_prob,exp_innings_runs


def cached_bookmaker(
    commentary_id,
    commentary_team,
    match_type_id,
    current_ball,
    current_score,
    remaining_wickets,
    card,
    current_innings,
    target_score,
    over_1,
    over_2,
    remainings_balls,
    total_overs,
):
    # Include all parameters relevant to simulation results in the key to avoid stale cache
    key = f"bookmaker_{commentary_id}_{commentary_team}_{match_type_id}_{current_ball}_{current_score}_{remaining_wickets}_{card}_{current_innings}_{target_score}_{over_1}_{over_2}_{remainings_balls}_{total_overs}"

    return simulation_cache.get_or_run(
        key,
        monte_carlo_simulation_bookmaker,
        commentary_id,
        commentary_team,
        match_type_id,
        current_ball,
        current_score,
        remaining_wickets,
        card,
        current_innings,
        target_score,
        over_1,
        over_2,
        remainings_balls,
        total_overs,
    )