"""Runnable example: python -m odbms.examples.user"""
import asyncio
from typing import List, Optional

from odbms import DBMS, EmailField, ManyToOne, Model


class User(Model):
    name: str
    email: str = EmailField(unique=True)
    age: Optional[int] = None
    tags: List[str] = []


class Post(Model):
    title: str
    author = ManyToOne('User')


async def main() -> None:
    await DBMS.initialize_async('sqlite', database=':memory:')
    await User.create_table_async()
    await Post.create_table_async()

    ama = await User(name='Ama', email='ama@example.com', age=31, tags=['admin']).save()
    await User(name='Kofi', email='kofi@example.com', age=25).save()
    await Post(title='Hello', author=ama).save()

    adults = await User.find({'age': {'$gte': 30}}, sort='-age')
    print('30+:', [u.name for u in adults])
    posts = await Post.find_many(eager_load=['author'])
    print('posts:', [(p.title, p.author.name) for p in posts])
    print('users:', await User.count(), 'total age:', await User.sum('age'))

    await DBMS.disconnect_async()


if __name__ == '__main__':
    asyncio.run(main())
