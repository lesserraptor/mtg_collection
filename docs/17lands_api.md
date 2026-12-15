# PREMIER DRAFT
curl --get 'https://www.17lands.com/api/card_data' --data-urlencode 'expansion=FRA' --data-urlencode 'event_type=PremierDraft' --data-urlencode 'time_period=ALL_TIME'

# QUICK DRAFT
curl --get 'https://www.17lands.com/api/card_data' --data-urlencode 'expansion=FRA' --data-urlencode 'event_type=QuickDraft' --data-urlencode 'time_period=ALL_TIME'

# PICK2 DRAFT
curl --get 'https://www.17lands.com/api/card_data' --data-urlencode 'expansion=FRA' --data-urlencode 'event_type=PickTwoDraft' --data-urlencode 'time_period=ALL_TIME'

# TOP USERS
curl --get 'https://www.17lands.com/api/card_data' --data-urlencode 'expansion=FRA' --data-urlencode 'event_type=PremierDraft' --data-urlencode 'time_period=ALL_TIME' --data-urlencode 'user_group=top'

# TIME PERIODS
curl --get 'https://www.17lands.com/api/card_data' --data-urlencode 'expansion=FRA' --data-urlencode 'event_type=PickTwoDraft' --data-urlencode 'time_period=ALL_EXCEPT_FIRST_WEEK'

# COLOR
curl --get 'https://www.17lands.com/api/card_data' --data-urlencode 'expansion=FRA' --data-urlencode 'event_type=PremierDraft' --data-urlencode 'time_period=ALL_TIME' --data-urlencode 'colors=W'

# TWO COLORS
curl --get 'https://www.17lands.com/api/card_data' --data-urlencode 'expansion=FRA' --data-urlencode 'event_type=PremierDraft' --data-urlencode 'time_period=ALL_TIME' --data-urlencode 'colors=WU'

# MULTICOLOR
curl --get 'https://www.17lands.com/api/card_data' --data-urlencode 'expansion=FRA' --data-urlencode 'event_type=PremierDraft' --data-urlencode 'time_period=ALL_TIME' --data-urlencode 'colors=multicolor'
# COLORLESS
curl --get 'https://www.17lands.com/api/card_data' --data-urlencode 'expansion=FRA' --data-urlencode 'event_type=PremierDraft' --data-urlencode 'time_period=ALL_TIME' --data-urlencode 'colors=colorless'

# Filtering rules
# - Use colors= (plural). Uppercase colour letters, no separator: colors=WU.
# - color= (singular, as in color=w~b) is silently IGNORED, not rejected. The
#   response is the all-decks data set, byte-identical to sending no filter at all.
#   A wrong-but-accepted filter therefore looks like a successful query.
# - Only the pair form (colors=WU) is verified live. The single-colour,
#   multicolour and colourless values above follow the same shape but are unverified.
