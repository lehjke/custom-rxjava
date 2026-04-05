package com.customrx;

public interface Disposable {
    void dispose();

    boolean isDisposed();
}
