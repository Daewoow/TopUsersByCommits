import aiohttp
import asyncio
from collections import defaultdict
import matplotlib.pyplot as plt
import requests
import time

organization = 'GoDaddy'
headers = {
    'Authorization': f'Bearer {input("Введите ваш GitHub Token: ")}',
    'Content-Type': 'application/json'
}


def check_rate_limit():
    headers_to_remaining = {
        'Accept': 'application/vnd.github+json',
        'Authorization': headers['Authorization'],
        'X-GitHub-Api-Version': '2022-11-28',
    }
    response = requests.get('https://api.github.com/rate_limit', headers=headers_to_remaining)
    remaining = int(response.json()['resources']['graphql']['remaining'])
    print(remaining)


async def get_query(session, query):
    try:
        async with session.post('https://api.github.com/graphql',
                                json={'query': query}, headers=headers, timeout=60) as response:
            if response.status == 200:
                return await response.json()
            elif response.status == 403:
                error_message = await response.text()
                print(f"{error_message}, подождём, лимит минутных запросов достигнут")
                await asyncio.sleep(60)
                return await get_query(session, query)
            else:
                return {}
    except aiohttp.ClientError as e:
        print(f"Ошибка сети: {e}")
        return {}


async def get_repos(session, org):
    repos = []
    has_next_page = True
    end_cursor = None

    while has_next_page:
        query = f'''
        {{
            organization(login: "{org}") {{
                repositories(first: 100, after: {f'"{end_cursor}"' if end_cursor else 'null'}) {{
                    pageInfo {{
                        endCursor
                        hasNextPage
                    }}
                    nodes {{
                        name
                    }}
                }}
            }}
        }}
        '''
        result = await get_query(session, query)
        try:
            repos.extend(result['data']['organization']['repositories']['nodes'])
            page_info = result['data']['organization']['repositories']['pageInfo']
            has_next_page = page_info['hasNextPage']
            end_cursor = page_info['endCursor']
        except KeyError:
            await asyncio.sleep(60)
            continue
    return repos


async def get_commits(session, repo, org):
    commits = []
    has_next_page = True
    end_cursor = None

    while has_next_page:
        query = f'''
        {{
            repository(owner: "{org}", name: "{repo}") {{
                defaultBranchRef {{
                    target {{
                        ... on Commit {{
                            history(first: 100, after: {f'"{end_cursor}"' if end_cursor else 'null'}) {{
                                pageInfo {{
                                    endCursor
                                    hasNextPage
                                }}
                                nodes {{
                                    message
                                    author {{
                                        email
                                    }}
                                }}
                            }}
                        }}
                    }}
                }}
            }}
        }}
        '''
        result = await get_query(session, query)
        try:
            history = result['data']['repository']['defaultBranchRef']['target']['history']
            commits.extend(history['nodes'])
            page_info = history['pageInfo']
            has_next_page = page_info['hasNextPage']
            end_cursor = page_info['endCursor']
        except KeyError:
            has_next_page = False
    return commits


def count_commits(commits):
    commit_count = defaultdict(int)
    for commit in commits:
        if 'Merge pull request #' not in commit['message']:
            author_email = commit['author']['email']
            commit_count[author_email] += 1
    return commit_count


async def process_repo(session, repo):
    repo_name = repo['name']
    print(f'Сейчас обрабатывается: {repo_name}')
    try:
        commits = await get_commits(session, repo_name, organization)
        return count_commits(commits)
    except TypeError:
        return {}


async def main():
    check_rate_limit()

    connector = aiohttp.TCPConnector(limit=10)
    async with aiohttp.ClientSession(connector=connector) as session:
        repos = await get_repos(session, organization)
        commit_count = defaultdict(int)

        sem = asyncio.Semaphore(10)

        async def limited_process(repo):
            async with sem:
                return await process_repo(session, repo)

        tasks = [limited_process(repo) for repo in repos]
        for future in asyncio.as_completed(tasks):
            repo_commit_count = await future
            for author, count in repo_commit_count.items():
                commit_count[author] += count

        sorted_commit_count = sorted(commit_count.items(), key=lambda x: x[1], reverse=True)

        print('ТОП-100 активных авторов:')
        for author, count in sorted_commit_count[:100]:
            print(f'{author}: {count} commits')

        authors = [author for author, count in sorted_commit_count[:50]]
        counts = [count for author, count in sorted_commit_count[:50]]
        plt.figure(figsize=(21, 10))
        plt.barh(authors, counts, color='skyblue')
        plt.xlabel('Количество коммитов')
        plt.title(f'Топ-50 активных авторов в {organization}')
        plt.gca().invert_yaxis()
        plt.tight_layout()
        plt.show()

if __name__ == '__main__':
    start_time = time.time()
    asyncio.run(main())
