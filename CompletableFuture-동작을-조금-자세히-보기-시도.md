   
     
   
### 쓰게 된 배경
* 실제 서비스에서 저를 포함한 개발자 분들이 병렬처리를 위해 CompletableFuture 를 사용했던 방식들에 대해 분석을 해보았습니다.
   *   결론은 "기존에 쓰던 대로 쓰면 문제 없다"입니다 ㅎㅎ
* 더 좋은 사용 방법도 있을 것 같은데 찾아보질 못해서 ㅠㅠ 
   
 
### CompletableFuture 설명
* 비동기 병렬 처리 등을 수행할때 사용
* 여러가지 병렬 처리를 위한 다양한 메소드가 제공됨.
* 그냥 스레드를 직접 만들어 사용할때보다 편리함
   * 실행 방법
   * 결과 처리

### 스프링에서 비동기 처리 구현시 활용 방법
* 이건 구글링 검색하면 잘나옴
  * 일단 ThreadPoolTaskExecutor를 스프링빈으로 만듬
     * 다수의 스레드를 관리하기 위한 스레드풀 관리용 클래스
  * 방법 1. 그 ThreadPoolTaskExecutor 를 CompletableFuture.supplyAsync(Supplier&#60;U&#62; supplier, Executor executor) 호출에 넣어서 비동기 동작 구현
    * supplier 에 원하는 비동기 동작을 넣음
  * 방법 2. 그 빈을 비동기 처리를 하고자 하는 메소드에 @Async 애노테이션을 붙이고 해당 ThreadPoolTaskExecutor 빈으로 설정
    * 그리고 리턴은 CompletableFuture 로 하고 결과는 CompletableFuture.completedFuture(메소드 호출) 로 넣음
    * 구글링하면 이 방법과 비슷한데 CompletableFuture 말고 AsyncResult(implements ListenableFuture)를 리턴하는 방식이 많이 보임
   
### supplyAsync 동작으로 보는 CompletableFuture 동작 
추측성 내용도 있습니다. 틀리거나 정확한 내용이 확인 되시면 언제든지 수정 등을 해주시면 감사하겠습니다 ^^;
   
* supplyAsync(Supplier<U> supplier, Executor executor)
   
  
``` java
public static <U> CompletableFuture<U> supplyAsync(Supplier<U> supplier,
                                                   Executor executor) {
    return asyncSupplyStage(screenExecutor(executor), supplier);
}
```
    
### asyncSupplyStage(Executor e, Supplier<U> f)
   
``` java
static <U> CompletableFuture<U> asyncSupplyStage(Executor e,
                                                 Supplier<U> f) {
    if (f == null) throw new NullPointerException();
    CompletableFuture<U> d = new CompletableFuture<U>();
    e.execute(new AsyncSupply<U>(d, f));
    return d;
}
```
    
* e.execute(new AsyncSupply<U>(CompletableFuture d, Supplier<U> f));
   * asyncSupply 를 통해서 리턴되는 값이 CompletableFuture 인데 그 변수가 병렬로 동작 시키려는 스레드의 변수로도 들어감
   
   
### AsyncSupply.run()
    
해당 CompletableFuture 객체의 result 값에 supplier 결과 넣는 동작 (그냥 스레드 돌려서 결과를 completableFuture 의 result 에 넣는다고 보면 될 듯.)
   
``` java
static final class AsyncSupply<T> extends ForkJoinTask<Void>
        implements Runnable, AsynchronousCompletionTask {
    CompletableFuture<T> dep; Supplier<T> fn;
    AsyncSupply(CompletableFuture<T> dep, Supplier<T> fn) {
        this.dep = dep; this.fn = fn;
    }
// 핵심 코드만 넣음

    public void run() {
       CompletableFuture<T> d; Supplier<T> f;
       if ((d = dep) != null && (f = fn) != null) {
          dep = null; fn = null;
	  if (d.result == null) {
            try {
    	        d.completeValue(f.get());
	    } catch (Throwable ex) {
             	d.completeThrowable(ex);
            }
          }
          d.postComplete();
       }
    }
}
```
    
  
     
   
Supplier 동작의 결과를 대상이 되는 CompletableFuture 에 집어 넣는 것으로 보임
* (심화) completeValue 내 동작의 UNSAFE 설명
   * https://www.manty.co.kr/bbs/detail/develop?id=77
* postComplete() 은 result 처리 완료시 트리거를 하기 위해 호출하는 것으로 보임 → "작업 완료됨!"
  
  
### join()
* 결과있으면 바로 리턴 없으면 기다림.
* 일정시간동안만 기다리고 그래도 결과가 없으면 Exception 을 리턴하는 get(long timeout, TimeUnit, unit) 도 확인됨.
   
  
   
   
### 느낀 점 
* 비동기 동작 처리를 할때 CompletableFuture 가 왜 편리한지를 알수 있었습니다.
* 스레드를 돌리고, 그 결과를 처리하는 동작을 작성하는게 CompletableFuture를 통해 작성하면 매우 간편해짐
* CompletableFuture.supplyAsync() 메소드에 스레드 처리 때마다 구현해야 할 것 같은 코드들이 다 작성되어있음.
     
     
  
***
   
  
  
  
  
  
  
### 스프링에서 ThreadExecutor 빈과 CompletableFuture의 조합으로 병렬처리를 진행하는 동작 분석 (Spring 5.2.5 기준)
  
* @Async 애노테이션의 이해 필요
* AsyncExecutionInterceptor.invoke() 동작에서 해당 메소드에 @Async 애노테이션이 있을 경우 그에 맞는 executor를 찾아서 메소드를 비동기 스레드로 돌리는 것으로 보임

``` java
/**
 * Intercept the given method invocation, submit the actual calling of the method to
 * the correct task executor and return immediately to the caller.
 * @param invocation the method to intercept and make asynchronous
 * @return {@link Future} if the original method returns {@code Future}; {@code null}
 * otherwise.
 */
@Override
@Nullable
public Object invoke(final MethodInvocation invocation) throws Throwable {
   Class<?> targetClass = (invocation.getThis() != null ? AopUtils.getTargetClass(invocation.getThis()) : null);
   Method specificMethod = ClassUtils.getMostSpecificMethod(invocation.getMethod(), targetClass);
   final Method userDeclaredMethod = BridgeMethodResolver.findBridgedMethod(specificMethod);

   AsyncTaskExecutor executor = determineAsyncExecutor(userDeclaredMethod);
   if (executor == null) {
      throw new IllegalStateException(
            "No executor specified and no default executor set on AsyncExecutionInterceptor either");
   }

   Callable<Object> task = () -> {
      try {
         Object result = invocation.proceed();
         if (result instanceof Future) {
            return ((Future<?>) result).get();
         }
      }
      catch (ExecutionException ex) {
         handleError(ex.getCause(), userDeclaredMethod, invocation.getArguments());
      }
      catch (Throwable ex) {
         handleError(ex, userDeclaredMethod, invocation.getArguments());
      }
      return null;
   };

   return doSubmit(task, executor, invocation.getMethod().getReturnType());
}

```
  
   
* doSubmit() - AsyncExecutionAspectSupport.doSubmit()
``` java
/**
 * Delegate for actually executing the given task with the chosen executor.
 * @param task the task to execute
 * @param executor the chosen executor
 * @param returnType the declared return type (potentially a {@link Future} variant)
 * @return the execution result (potentially a corresponding {@link Future} handle)
 */
@Nullable
protected Object doSubmit(Callable<Object> task, AsyncTaskExecutor executor, Class<?> returnType) {
   if (CompletableFuture.class.isAssignableFrom(returnType)) {
      return CompletableFuture.supplyAsync(() -> {
         try {
            return task.call();
         }
         catch (Throwable ex) {
            throw new CompletionException(ex);
         }
      }, executor);
   }
   else if (ListenableFuture.class.isAssignableFrom(returnType)) {
      return ((AsyncListenableTaskExecutor) executor).submitListenable(task);
   }
   else if (Future.class.isAssignableFrom(returnType)) {
      return executor.submit(task);
   }
   else {
      executor.submit(task);
      return null;
   }
}
```
  
* CompletableFuture.supplyAsync() 를 통해 @Async 애노테이션이 붙은 메소드를 실행함
  
* 이렇게 되면 위에 AsyncExecutionInterceptor.invoke()의 
return ((Future<?>) result).get();
동작에서 작업을 수행하고 결과가 CompletableFuture로 들어가게됨
* @Async 메소드의 리턴을 CompletableFuture 로 하는건 일종의 Wrapping 기능으로만 이용되는 것으로 보여짐
   * ComletableFuture 클래스 분기 처리 하려고
  
  
  
* 4.1.5 버전에는 CompletableFuture 처리 관련 코드가 없던걸로 보아 이를 지원하기 위한 로직 및 나름의 정책을 추가한것으로 보여짐
  

    
  
***
  
  
  
  
### 참고 내용
* 4.1.5 버전의 AsyncExecutionInterceptor.invoke() - CompletableFuture 관련 처리가 없음
``` java
/**
 * Intercept the given method invocation, submit the actual calling of the method to
 * the correct task executor and return immediately to the caller.
 * @param invocation the method to intercept and make asynchronous
 * @return {@link Future} if the original method returns {@code Future}; {@code null}
 * otherwise.
 */
@Override
public Object invoke(final MethodInvocation invocation) throws Throwable {
   Class<?> targetClass = (invocation.getThis() != null ? AopUtils.getTargetClass(invocation.getThis()) : null);
   Method specificMethod = ClassUtils.getMostSpecificMethod(invocation.getMethod(), targetClass);
   final Method userDeclaredMethod = BridgeMethodResolver.findBridgedMethod(specificMethod);

   AsyncTaskExecutor executor = determineAsyncExecutor(userDeclaredMethod);
   if (executor == null) {
      throw new IllegalStateException(
            "No executor specified and no default executor set on AsyncExecutionInterceptor either");
   }

   Callable<Object> task = new Callable<Object>() {
      @Override
      public Object call() throws Exception {
         try {
            Object result = invocation.proceed();
            if (result instanceof Future) {
               return ((Future<?>) result).get();
            }
         }
         catch (Throwable ex) {
            handleError(ex, userDeclaredMethod, invocation.getArguments());
         }
         return null;
      }
   };

   Class<?> returnType = invocation.getMethod().getReturnType();
   if (ListenableFuture.class.isAssignableFrom(returnType)) {
      return ((AsyncListenableTaskExecutor) executor).submitListenable(task);
   }
   else if (Future.class.isAssignableFrom(returnType)) {
      return executor.submit(task);
   }
   else {
      executor.submit(task);
      return null;
   }
}
```



* AnnotationAsyncExecutionInterceptor 의 getExecutorQualifier() 메소드도 확인 
``` java
/**
 * Return the qualifier or bean name of the executor to be used when executing the
 * given method, specified via {@link Async#value} at the method or declaring
 * class level. If {@code @Async} is specified at both the method and class level, the
 * method's {@code #value} takes precedence (even if empty string, indicating that
 * the default executor should be used preferentially).
 * @param method the method to inspect for executor qualifier metadata
 * @return the qualifier if specified, otherwise empty string indicating that the
 * {@linkplain #setExecutor(Executor) default executor} should be used
 * @see #determineAsyncExecutor(Method)
 */
@Override
@Nullable
protected String getExecutorQualifier(Method method) {
   // Maintainer's note: changes made here should also be made in
   // AnnotationAsyncExecutionAspect#getExecutorQualifier
   Async async = AnnotatedElementUtils.findMergedAnnotation(method, Async.class);
   if (async == null) {
      async = AnnotatedElementUtils.findMergedAnnotation(method.getDeclaringClass(), Async.class);
   }
   return (async != null ? async.value() : null);
}
```

* CompletableFuture.completedFuture(원하는 동작)
   * 매개변수로 넣은 결과를 CompletableFuture 형태로 받음
``` java
/**
 * Returns a new CompletableFuture that is already completed with
 * the given value.
 *
 * @param value the value
 * @param <U> the type of the value
 * @return the completed CompletableFuture
 */
public static <U> CompletableFuture<U> completedFuture(U value) {
    return new CompletableFuture<U>((value == null) ? NIL : value);
}
```

   * 코드만 보자면 completedFuture() 동작만으론 비동기 처리 그런거 없음 그냥 CompletableFuture 형태로 결과값 셋팅하고 받는거.