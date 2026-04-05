package com.customrx;

public interface ObservableEmitter<T> {
    void onNext(T item);

    void onError(Throwable t);

    void onComplete();

    boolean isDisposed();

    void addDisposable(Disposable disposable);
}
