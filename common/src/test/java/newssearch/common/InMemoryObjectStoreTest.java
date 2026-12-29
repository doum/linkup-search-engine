package newssearch.common;

class InMemoryObjectStoreTest implements ObjectStoreContract {

    private final ObjectStore store = new InMemoryObjectStore();

    @Override
    public ObjectStore store() {
        return store;
    }
}
