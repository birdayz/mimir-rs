//! Regression tests for the querier's blocking bridges and cancellation paths.

use tokio::runtime::{Handle, RuntimeFlavor};

use super::*;

fn flavor_inside_block_on() -> RuntimeFlavor {
    block_on(async {
        tokio::task::yield_now().await;
        Handle::current().runtime_flavor()
    })
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn block_on_from_a_runtime_worker_thread_stays_on_the_runtime() {
    let flavor = tokio::task::spawn_blocking(flavor_inside_block_on)
        .await
        .expect("blocking task");
    assert_eq!(flavor, RuntimeFlavor::MultiThread);
    let flavor = tokio::spawn(async { tokio::task::block_in_place(flavor_inside_block_on) })
        .await
        .expect("worker task");
    assert_eq!(flavor, RuntimeFlavor::MultiThread);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn block_on_from_a_plain_thread_that_entered_the_runtime_reuses_it() {
    let handle = Handle::current();
    let flavor = std::thread::spawn(move || {
        let _entered = handle.enter();
        flavor_inside_block_on()
    })
    .join()
    .expect("plain thread must not panic in block_on");
    assert_eq!(flavor, RuntimeFlavor::MultiThread);
}

#[tokio::test(flavor = "multi_thread", worker_threads = 2)]
async fn block_on_from_a_plain_thread_without_a_runtime_still_works() {
    let flavor = std::thread::spawn(flavor_inside_block_on)
        .join()
        .expect("plain thread");
    assert_eq!(flavor, RuntimeFlavor::CurrentThread);
}
