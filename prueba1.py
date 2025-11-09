import praw
from reddit_config import REDDIT

reddit = praw.Reddit(client_id=REDDIT['client_id'],
                     client_secret=REDDIT['client_secret'],
                     user_agent=REDDIT['user_agent'])

for submission in reddit.subreddit("python").hot(limit=5):
    print(submission.title)