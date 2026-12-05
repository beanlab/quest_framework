"""Public key/value storage contract across memory and real filesystem stores."""
import asyncio

import pytest

from quest import FileSystemKeyValueStore, InMemoryKeyValueStore, KeyValueStore


@pytest.fixture
def store() -> KeyValueStore:
    # General contract scenarios use the official in-memory implementation;
    # filesystem-specific durability cases below exercise the disk backend.
    return InMemoryKeyValueStore()


@pytest.mark.asyncio
async def test_put_replace_remove_and_missing_keys(store):
    # Scenario: insertion, replacement and repeated deletion work without loading,
    # and a stored null value is distinguishable from an absent key.
    assert await store.items() == []
    assert not await store.has_key('key')
    await store.remove('key')
    await store.put('key', None)
    assert await store.has_key('key')
    assert dict(await store.items()) == {'key': None}

    value = {'nested': [None, True, False, 3, 2.5, 'café', {'empty': []}]}
    await store.put('key', value)
    assert dict(await store.items()) == {'key': value}
    await store.remove('key')
    await store.remove('key')
    assert not await store.has_key('key')
    assert await store.items() == []


@pytest.mark.asyncio
async def test_values_and_snapshots_are_detached(store):
    # Scenario: neither caller-owned values nor returned snapshots can mutate
    # storage, and later writes cannot mutate an earlier snapshot.
    value = {'nested': [1]}
    await store.put('key', value)
    value['nested'].append(2)
    snapshot = await store.items()
    assert dict(snapshot) == {'key': {'nested': [1]}}

    dict(snapshot)['key']['nested'].append(3)
    assert dict(await store.items()) == {'key': {'nested': [1]}}
    await store.put('key', {'replacement': True})
    await store.remove('key')
    assert dict(snapshot) == {'key': {'nested': [1, 3]}}


@pytest.mark.asyncio
async def test_concurrent_mutations_preserve_independent_keys(store):
    # Scenario: concurrent operations on one instance do not lose unrelated
    # registrations; repeated concurrent deletions are harmless.
    await asyncio.gather(*(store.put(str(i), {'value': i}) for i in range(30)))
    assert dict(await store.items()) == {str(i): {'value': i} for i in range(30)}
    await asyncio.gather(*(store.remove(str(i)) for i in range(15) for _ in range(2)))
    assert dict(await store.items()) == {str(i): {'value': i} for i in range(15, 30)}


@pytest.mark.asyncio
async def test_filesystem_missing_store_does_not_create_files(tmp_path):
    # Scenario: constructing, reading, and deleting from an absent store cause
    # no filesystem writes; the first put creates the directory lazily.
    root = tmp_path / 'missing' / 'store'
    store = FileSystemKeyValueStore(root)
    assert not root.exists()
    assert await store.items() == []
    assert not await store.has_key('missing')
    await store.remove('missing')
    assert not root.exists()
    await store.put('key', True)
    assert root.is_dir()


@pytest.mark.asyncio
async def test_filesystem_reopens_opaque_keys_and_deletes_without_loading(tmp_path):
    # Scenario: a fresh instance discovers committed values, including empty,
    # Unicode and path-like keys, and permanently deletes without explicit load.
    root = tmp_path / 'store'
    store = FileSystemKeyValueStore(root)
    values = {'': None, '../outside/☃': {'nested': ['café']}, 'a/b': 42}
    for key, value in values.items():
        await store.put(key, value)
    assert len(list(root.iterdir())) == len(values)
    assert {path.name for path in tmp_path.iterdir()} == {'store'}

    reopened = FileSystemKeyValueStore(root)
    assert await reopened.has_key('../outside/☃')
    assert dict(await reopened.items()) == values
    await reopened.put('a/b', 'replacement')
    await reopened.remove('../outside/☃')
    await reopened.remove('../outside/☃')
    assert dict(await FileSystemKeyValueStore(root).items()) == {'': None, 'a/b': 'replacement'}


@pytest.mark.asyncio
async def test_filesystem_store_directories_are_isolated(tmp_path):
    # Scenario: the same key in separate store directories has independent data
    # and deleting it from one store does not affect the other.
    first = FileSystemKeyValueStore(tmp_path / 'first')
    second = FileSystemKeyValueStore(tmp_path / 'second')
    await first.put('shared', 1)
    await second.put('shared', 2)
    await first.remove('shared')
    assert await first.items() == []
    assert dict(await second.items()) == {'shared': 2}


@pytest.mark.asyncio
async def test_filesystem_errors_propagate(tmp_path):
    # Scenario: an invalid root (a file, not a directory) is not silently treated
    # as an empty store or a successful write, and construction still does no I/O.
    root = tmp_path / 'not-a-directory'
    root.write_text('occupied')
    store = FileSystemKeyValueStore(root)
    with pytest.raises(NotADirectoryError):
        await store.items()
    with pytest.raises(FileExistsError):
        await store.put('key', 1)
    assert root.read_text() == 'occupied'
