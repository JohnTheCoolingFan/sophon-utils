pub async fn with_retries<F, Fut, T, E>(repeater: F, retries_count: usize) -> Result<T, E>
where
    F: FnMut() -> Fut,
    Fut: Future<Output = Result<T, E>>,
{
    let mut result = None;
    let attempts = std::iter::repeat_with(repeater).take(retries_count);
    for fut in attempts {
        match fut.await {
            Ok(val) => return Ok(val),
            Err(err) => result = Some(Err(err)),
        }
    }
    result.expect("The stream must have at least one element")
}
