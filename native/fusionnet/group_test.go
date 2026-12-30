package fusionnet

import (
 "sync"
 "testing"
)
func TestLaneReservations(t *testing.T){
 var a laneLoad
 var leases []func()
 for i,want:=range []int{0,1,0,1,2,2,0,1}{
  lane,done:=a.acquire(3,false)
  if lane!=want{t.Fatal(i,lane,want)}
  leases=append(leases,done)
 }
 i,release:=a.acquire(3,true); release()
 if i!=2 || a.active!=[3]int{3,3,2} {t.Fatal(a.active)}
 var wg sync.WaitGroup
 for _,done:=range leases{
  for range 2 {wg.Add(1);go func(){defer wg.Done();done()}()}
 }
 wg.Wait()
 if a.active!=[3]int{} {t.Fatal("unexpected count")}
 for n:=1;n<4;n++{
  for range 128 {wg.Add(1);go func(){defer wg.Done();i,done:=a.acquire(n,false);defer done();if i<0||i>=n{t.Error("range")}}()}
  wg.Wait()
 }
 if a.active!=[3]int{} {t.Fatal("release")}
}
