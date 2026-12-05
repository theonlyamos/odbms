"""Relationship fields (ManyToOne, OneToOne, OneToMany, ManyToMany), run against every backend."""
import pytest

from odbms import Model
from models import Article, Author, Tag


@pytest.fixture
async def graph(db):
    for model in (Author, Tag, Article):
        await model.create_table_async()
    ama = await Author(name='Ama').save()
    kofi = await Author(name='Kofi').save()
    esi = await Author(name='Esi').save()
    tags = [await Tag(label=label).save() for label in ('python', 'db', 'async')]
    article = Article(title='Hello', author=ama, tags=tags[:2])
    article.editor = kofi
    article.reviewers = [kofi, esi]
    await article.save()
    return {'ama': ama, 'kofi': kofi, 'esi': esi, 'tags': tags, 'article': article}


async def test_assignment_stores_ids(graph):
    article = graph['article']
    assert article.author_id == graph['ama'].id
    assert article.tags_ids == [graph['tags'][0].id, graph['tags'][1].id]
    assert article.author is graph['ama']  # cached from assignment
    assert 'author' not in article.model_dump()


async def test_reload_then_fetch_related(graph):
    article = await Article.get(graph['article'].id)
    assert article.author is None and article.tags == []  # not loaded yet
    assert article.author_id == graph['ama'].id
    author = await article.fetch_related('author')
    assert author.name == 'Ama' and article.author is author
    assert [t.label for t in await article.fetch_related('tags')] == ['python', 'db']
    assert (await article.fetch_related('editor')).name == 'Kofi'
    assert [a.name for a in await article.fetch_related('reviewers')] == ['Kofi', 'Esi']


async def test_eager_loading(graph):
    second = await Article(title='Second', author=graph['kofi'], tags=[graph['tags'][2]]).save()
    articles = await Article.find_many(eager_load=['author', 'tags'], sort='title')
    assert [a.title for a in articles] == ['Hello', 'Second']
    assert [a.author.name for a in articles] == ['Ama', 'Kofi']
    assert [[t.label for t in a.tags] for a in articles] == [['python', 'db'], ['async']]
    assert second.id is not None


async def test_get_related(graph):
    author = await Article.get_related(graph['article'].id, 'author')
    assert author.name == 'Ama'
    with pytest.raises(ValueError):
        await Article.get_related(graph['article'].id, 'title')


async def test_clearing_a_relationship(graph):
    article = await Article.get(graph['article'].id)
    article.author = None
    article.tags = []
    await article.save()
    again = await Article.get(article.id)
    assert again.author_id is None and again.tags_ids == []
    assert await again.fetch_related('author') is None


async def test_bad_assignment(graph):
    with pytest.raises(ValueError):
        graph['article'].tags = graph['tags'][0]
    with pytest.raises(ValueError):
        await graph['article'].fetch_related('title')


async def test_json_includes_loaded_relationships(graph):
    article = await Article.get(graph['article'].id)
    await article.fetch_related('author')
    data = article.json()
    assert data['author']['name'] == 'Ama'
    assert data['tags'] == []  # not loaded


async def test_cascade_delete(graph):
    article = await Article.get(graph['article'].id)
    await article.delete(cascade=True)
    assert await Article.get(article.id) is None
    assert await Author.get(graph['kofi'].id) is None  # editor is cascade=True
    assert await Author.get(graph['ama'].id) is not None  # author is not
    assert await Tag.count() == 3


async def test_delete_many_cascade(graph):
    assert await Article.delete_many({'title': 'Hello'}, cascade=True) == 1
    assert await Author.count() == 2


def test_resolve_model_references():
    assert Model._resolve_model('Author') is Author
    assert Model._resolve_model('models.Author') is Author
    assert Model._resolve_model(Tag) is Tag
    with pytest.raises(ValueError):
        Model._resolve_model('Nope')
